//! Native preparation and reconciliation of T-Bank order requests.
//!
//! Pinned public protocol: RussianInvestments/investAPI
//! 3eaf23a25f598fe483c913184acdbd9132bc68d2, orders.proto/common.proto.
//! Preparation has no I/O. Broker response prices and commissions are not
//! synthesized into per-fill economics from aggregate order totals.

use std::{collections::HashSet, fmt::Display, time::Duration};

use anyhow::Context;
use jiff::Timestamp;
use nautilus_common::{
    cache::Cache,
    clients::ClientConnectionIssue,
    messages::execution::{ModifyOrder, SubmitOrder},
};
use nautilus_core::{UUID4, UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    data::QuoteTick,
    enums::{ContingencyType, OrderSide, OrderStatus, OrderType, TimeInForce, TriggerType},
    events::{OrderEventAny, OrderInitialized, OrderReleased, OrderSubmitted},
    financial::{DatedTerms, ExactMoney, QuoteConvention, TermsBook},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, OrderListId, PositionId, StrategyId,
        TradeId,
    },
    orders::{Order, OrderAny},
    types::{Currency, Price},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::{
    common::segment,
    provider::{InstrumentFamily, VerifiedInstrument},
    tbank::{Environment, Quotation, integer},
};

// Emulator-held commands retain the original creation time. Start the
// broker admission window only at the verified native release.
pub(crate) fn submission_time(
    command: &SubmitOrder,
    cached: &OrderAny,
    release_id: Option<UUID4>,
) -> anyhow::Result<UnixNanos> {
    let Some(id) = release_id else {
        return Ok(command.ts_init);
    };
    let OrderEventAny::Released(release) = cached.last_event() else {
        anyhow::bail!("missing order release timestamp");
    };
    anyhow::ensure!(
        release.event_id == id && release.ts_init >= command.ts_init,
        "inconsistent order release timestamp"
    );
    Ok(release.ts_init)
}

// A held bond stop can span multiple accrual publications. Only a
// proven local release can start a new window for the broker reference.
pub(crate) fn bond_admission_time(
    command: &SubmitOrder,
    cached: &OrderAny,
) -> anyhow::Result<UnixNanos> {
    let release = match cached.status() {
        OrderStatus::Initialized => None,
        OrderStatus::Released => Some(validate_local_release(command, cached)?),
        _ => anyhow::bail!("bond order is neither initialized nor released"),
    };
    submission_time(command, cached, release)
}

#[derive(Debug)]
pub(crate) enum CommandTimeError {
    Future,
    Stale,
}

impl Display for CommandTimeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Future => "future T-Bank command",
            Self::Stale => "stale T-Bank command",
        })
    }
}

// Use one budget for the entire native command, including waits between legs.
pub(crate) fn command_time_left(
    start: UnixNanos,
    now: UnixNanos,
    max_age_ns: u64,
) -> anyhow::Result<Duration> {
    let elapsed = now
        .as_u64()
        .checked_sub(start.as_u64())
        .context(CommandTimeError::Future)?;
    (max_age_ns > 0 && elapsed <= max_age_ns)
        .then_some(())
        .context(CommandTimeError::Stale)?;
    Ok(Duration::from_nanos(max_age_ns - elapsed))
}

/// Verify local release on the cache thread before sending the command to a worker.
/// The emulator preserves the triggering instrument on a transformed limit.
/// Only the outgoing copy may drop this provenance after the release is proven.
pub(crate) fn resolve_local_release(
    command: &mut SubmitOrder,
    cached: &OrderAny,
    cache: &Cache,
    client: ClientId,
    environment: Environment,
) -> anyhow::Result<Option<UUID4>> {
    anyhow::ensure!(
        cached.emulation_trigger().is_none()
            && cached.venue_order_id().is_none()
            && cached.filled_qty().is_zero(),
        "order still emulated or already dispatched"
    );

    if cached.status() == OrderStatus::Initialized {
        anyhow::ensure!(
            cached.init_event().emulation_trigger.is_none()
                && cached.contingency_type().is_none()
                && cached.order_list_id().is_none()
                && cached.linked_order_ids().is_none_or(<[_]>::is_empty)
                && cached.parent_order_id().is_none()
                && cached.trigger_instrument_id().is_none()
                && command.order_init.trigger_instrument_id.is_none(),
            "unreleased trigger instrument or contingency"
        );
        return Ok(None);
    }

    let release = validate_local_release(command, cached)?;

    if command.order_init.contingency_type == Some(ContingencyType::Oco) {
        anyhow::ensure!(
            environment == Environment::Sandbox,
            "local OCO release requires sandbox"
        );
        verify_local_oco(cache, cached, client)?;
        // OrderManager owns the contingency in the native cache. The broker
        // receives just the released leg, never a synthetic second order.
        command.order_init.contingency_type = None;
        command.order_init.order_list_id = None;
        command.order_init.linked_order_ids = None;
    }
    command.order_init.trigger_instrument_id = None;
    Ok(Some(release))
}

pub(crate) fn validate_local_release(
    command: &SubmitOrder,
    cached: &OrderAny,
) -> anyhow::Result<UUID4> {
    let [
        OrderEventAny::Initialized(original),
        ..,
        OrderEventAny::Initialized(transformed),
        OrderEventAny::Released(release),
    ] = cached.events_ref()
    else {
        anyhow::bail!("missing local order release history");
    };
    anyhow::ensure!(
        cached.status() == OrderStatus::Released
            && cached.venue_order_id().is_none()
            && cached.filled_qty().is_zero()
            && cached.emulation_trigger().is_none()
            && original.emulation_trigger.is_some()
            && original.event_id != transformed.event_id
            && original.trader_id == command.trader_id
            && original.strategy_id == command.strategy_id
            && original.instrument_id == command.instrument_id
            && original.client_order_id == command.client_order_id
            && original.order_side == transformed.order_side
            && original.reduce_only == transformed.reduce_only
            && original.quote_quantity == transformed.quote_quantity
            && (transformed.order_type != OrderType::Limit
                || (original.time_in_force == transformed.time_in_force
                    && original.post_only == transformed.post_only))
            && original.order_list_id == transformed.order_list_id
            && original.contingency_type == transformed.contingency_type
            && original.parent_order_id == transformed.parent_order_id
            && original.linked_order_ids == transformed.linked_order_ids
            && transformed == &command.order_init
            && transformed.emulation_trigger.is_none()
            && release.client_order_id == command.client_order_id
            && release.instrument_id == command.instrument_id
            && release.strategy_id == command.strategy_id
            && release.trader_id == command.trader_id,
        "cached release differs from command"
    );

    if let Some(trigger) = transformed.trigger_instrument_id {
        anyhow::ensure!(
            transformed.order_type == OrderType::Limit
                && trigger
                    == original
                        .trigger_instrument_id
                        .unwrap_or(original.instrument_id)
                && cached.trigger_instrument_id() == Some(trigger),
            "released trigger instrument mismatch"
        );
    }
    Ok(release.event_id)
}

// Both members must still be identifiable from their events after restart.
// A second released leg, even before broker acknowledgement, closes admission.
fn verify_local_oco(cache: &Cache, order: &OrderAny, client: ClientId) -> anyhow::Result<()> {
    anyhow::ensure!(order.account_id().is_none(), "OCO order already submitted");
    verify_oco_link(cache, order, client, false)
}

// During recovery the peer may already have been canceled locally, including
// after a partial fill. Never treat another released leg as a held sibling.
fn verify_oco_link(
    cache: &Cache,
    order: &OrderAny,
    client: ClientId,
    recovering: bool,
) -> anyhow::Result<()> {
    let own = order.client_order_id();
    let list_id = order.order_list_id().context("missing local OCO list")?;
    let Some(&[peer]) = order.linked_order_ids() else {
        anyhow::bail!("local OCO requires exactly one sibling");
    };
    let other = cache.try_order_owned(&peer)?;
    anyhow::ensure!(
        peer != own
            && cache.client_id(&own) == Some(&client)
            && cache.client_id(&peer) == Some(&client)
            && order.parent_order_id().is_none()
            && other.parent_order_id().is_none()
            && other.contingency_type() == Some(ContingencyType::Oco)
            && other.order_list_id() == Some(list_id)
            && other.linked_order_ids() == Some(&[own][..])
            && other.trader_id() == order.trader_id()
            && other.strategy_id() == order.strategy_id()
            && other.instrument_id() == order.instrument_id()
            && other.order_side() == order.order_side()
            && other.quantity() == order.quantity()
            && ((other.is_emulated() && other.emulation_trigger().is_some())
                || (recovering
                    && other.status() == OrderStatus::Canceled
                    && other.init_event().emulation_trigger.is_some()
                    && !other.events_ref().iter().any(|event| matches!(
                        event,
                        OrderEventAny::Released(_) | OrderEventAny::Submitted(_)
                    ))))
            && !other.is_post_only()
            && !other.is_reduce_only()
            && !other.is_quote_quantity()
            && other.time_in_force() == TimeInForce::Day
            && order.time_in_force() == TimeInForce::Day
            && other.account_id().is_none()
            && other.venue_order_id().is_none()
            && other.filled_qty().is_zero()
            && other.exec_algorithm_id().is_none()
            && other.exec_spawn_id().is_none(),
        "local OCO sibling is not held or has conflicting ownership"
    );

    if let Some(list) = cache.order_list(&list_id) {
        anyhow::ensure!(
            list.strategy_id == order.strategy_id()
                && list.instrument_id == order.instrument_id()
                && list.len() == 2
                && list.client_order_ids.contains(&own)
                && list.client_order_ids.contains(&peer),
            "local OCO list membership mismatch"
        );
    }
    Ok(())
}

// A broker status report identifies only the working leg. Prove the local
// release and reciprocal ownership before the emulator reactivates its peer.
pub(crate) fn verify_active_oco(
    cache: &Cache,
    order: &OrderAny,
    client: ClientId,
    intent: &PreparedOrder,
) -> anyhow::Result<()> {
    let original = order.init_event();
    if original.contingency_type != Some(ContingencyType::Oco)
        && order.contingency_type() != Some(ContingencyType::Oco)
    {
        return Ok(());
    }
    let expected = intent
        .release_submission()
        .context("missing OCO submission evidence")?;
    let events = order.events_ref();
    let index = events
        .iter()
        .position(|event| matches!(event, OrderEventAny::Submitted(_)))
        .context("missing submitted OCO leg")?;
    let [
        ..,
        OrderEventAny::Initialized(transformed),
        OrderEventAny::Released(release),
    ] = &events[..index]
    else {
        anyhow::bail!("missing OCO release history");
    };
    anyhow::ensure!(
        events[index] == OrderEventAny::Submitted(expected)
            && expected.causation_id == Some(release.event_id)
            && events[..=index].iter().all(|event| {
                event.client_order_id() == order.client_order_id()
                    && event.trader_id() == order.trader_id()
                    && event.strategy_id() == order.strategy_id()
                    && event.instrument_id() == order.instrument_id()
            })
            && Some(expected.account_id) == order.account_id()
            && original.emulation_trigger.is_some()
            && original.contingency_type == Some(ContingencyType::Oco)
            && original.order_list_id == order.order_list_id()
            && original.linked_order_ids.as_deref() == order.linked_order_ids()
            && original.event_id != transformed.event_id
            && transformed.contingency_type == original.contingency_type
            && transformed.order_list_id == original.order_list_id
            && transformed.linked_order_ids == original.linked_order_ids
            && transformed.emulation_trigger.is_none()
            && order.emulation_trigger().is_none()
            && order.contingency_type() == original.contingency_type,
        "active OCO release differs from retained submission"
    );
    verify_oco_link(cache, order, client, true)
}

/// Explicit broker order policy; no implicit GTC-to-DAY translation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum OrderInstruction {
    Market,
    LimitDay,
    LimitIoc,
    LimitFok,
}

impl OrderInstruction {
    pub(crate) fn check_family(self, family: InstrumentFamily) -> anyhow::Result<()> {
        match self {
            Self::Market => anyhow::ensure!(
                matches!(family, InstrumentFamily::Share | InstrumentFamily::Fund),
                "market order family not admitted"
            ),
            Self::LimitFok => anyhow::ensure!(
                !matches!(family, InstrumentFamily::Future | InstrumentFamily::Option),
                "FOK not admitted for derivatives"
            ),
            Self::LimitDay | Self::LimitIoc => {}
        }
        Ok(())
    }

    pub(crate) const fn is_immediate_limit(self) -> bool {
        matches!(self, Self::LimitIoc | Self::LimitFok)
    }

    pub(crate) fn check_submission_day(self, at: UnixNanos) -> anyhow::Result<()> {
        if self == Self::LimitFok {
            use jiff::{civil::Weekday, tz::TimeZone};

            let day = Timestamp::from_nanosecond(i128::from(at.as_u64()))?
                .to_zoned(TimeZone::get("Europe/Moscow")?)
                .weekday();
            anyhow::ensure!(
                !matches!(day, Weekday::Saturday | Weekday::Sunday),
                "FOK unavailable during weekend trading"
            );
        }
        Ok(())
    }

    fn wire_time_in_force(self) -> &'static str {
        match self {
            Self::Market | Self::LimitDay => "TIME_IN_FORCE_DAY",
            Self::LimitIoc => "TIME_IN_FORCE_FILL_AND_KILL",
            Self::LimitFok => "TIME_IN_FORCE_FILL_OR_KILL",
        }
    }

    // A missing REST field leaves the durable instruction in force. As on
    // the private stream, an unspecified value cannot prove IOC or FOK.
    fn matches_reported_time_in_force(self, raw: &Value) -> bool {
        raw.get("timeInForce").is_none_or(|value| {
            value == self.wire_time_in_force()
                || (!self.is_immediate_limit() && value == "TIME_IN_FORCE_UNSPECIFIED")
        })
    }

    pub(crate) fn from_native(kind: OrderType, tif: TimeInForce) -> anyhow::Result<Self> {
        Ok(match (kind, tif) {
            (OrderType::Market, TimeInForce::Day) => Self::Market,
            (OrderType::Limit, TimeInForce::Day) => Self::LimitDay,
            (OrderType::Limit, TimeInForce::Ioc) => Self::LimitIoc,
            (OrderType::Limit, TimeInForce::Fok) => Self::LimitFok,
            _ => anyhow::bail!("unsupported native order type/time in force"),
        })
    }

    pub(crate) const fn native_type(self) -> (OrderType, TimeInForce) {
        match self {
            Self::Market => (OrderType::Market, TimeInForce::Day),
            Self::LimitDay => (OrderType::Limit, TimeInForce::Day),
            Self::LimitIoc => (OrderType::Limit, TimeInForce::Ioc),
            Self::LimitFok => (OrderType::Limit, TimeInForce::Fok),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PriceUnit {
    Points,
    Currency,
}

impl PriceUnit {
    pub(crate) const fn wire(self) -> &'static str {
        match self {
            Self::Points => "PRICE_TYPE_POINT",
            Self::Currency => "PRICE_TYPE_CURRENCY",
        }
    }
}

// Keep the exact point conversion with the request so replay never uses a
// newer tick value. A stage stores notional per contract, not cash paid.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct FuturesTick {
    increment_nanos: i128,
    value: ExactMoney,
}

impl FuturesTick {
    fn from_terms(terms: &DatedTerms) -> anyhow::Result<Self> {
        let QuoteConvention::Points { tick_value } = terms.money.quotation else {
            anyhow::bail!("missing futures point terms");
        };
        Ok(Self {
            increment_nanos: ratio(terms.money.price_increment, Decimal::ONE, 9)?,
            value: ExactMoney {
                currency: terms.money.currency,
                amount_nanos: ratio(tick_value, Decimal::ONE, 9)?,
            },
        })
    }

    fn convert(value: i128, from: i128, to: i128) -> anyhow::Result<i128> {
        anyhow::ensure!(
            from > 0 && to > 0 && value % from == 0,
            "off-grid futures price"
        );
        (value / from)
            .checked_mul(to)
            .context("futures quote overflow")
    }

    fn notional(&self, points: Decimal) -> anyhow::Result<ExactMoney> {
        Ok(ExactMoney {
            currency: self.value.currency,
            amount_nanos: Self::convert(
                ratio(points, Decimal::ONE, 9)?,
                self.increment_nanos,
                self.value.amount_nanos,
            )?,
        })
    }

    // GetOrders has no priceType selector. Convert the monetary form
    // only for that endpoint, retaining strict point checks on order RPCs.
    fn normalize_list_price(&self, value: &mut Value) -> anyhow::Result<()> {
        let wire: WireMoney = serde_json::from_value(value.clone())?;
        if wire.currency.eq_ignore_ascii_case("pt.") {
            return Ok(());
        }
        anyhow::ensure!(
            wire.currency.eq_ignore_ascii_case("rub"),
            "unexpected futures list currency"
        );
        let points = self.points(wire.exact()?)?;
        *value = wire_price(ratio(points, Decimal::ONE, 9)?)?;
        value["currency"] = json!("pt.");
        Ok(())
    }

    fn points(&self, notional: ExactMoney) -> anyhow::Result<Decimal> {
        anyhow::ensure!(
            notional.currency == self.value.currency,
            "futures currency mismatch"
        );
        Ok(Decimal::try_from_i128_with_scale(
            Self::convert(
                notional.amount_nanos,
                self.value.amount_nanos,
                self.increment_nanos,
            )?,
            9,
        )?)
    }
}

// Active order reports have no locally prepared intent. GetOrders can
// quote a future in RUB while GetOrderState is explicitly requested in points.
pub(crate) fn derivative_limit_price(
    mut wire: Value,
    terms: &DatedTerms,
    future: bool,
    listed: bool,
) -> anyhow::Result<Decimal> {
    if future && listed {
        FuturesTick::from_terms(terms)?.normalize_list_price(&mut wire)?;
    }
    let money: WireMoney = serde_json::from_value(wire)?;
    let value = money.value.decimal()?;
    anyhow::ensure!(
        money
            .currency
            .eq_ignore_ascii_case(if future { "pt." } else { "rub" })
            && (future || value > Decimal::ZERO),
        "invalid derivative limit currency or premium"
    );
    ratio(value, terms.money.price_increment, 0)?;
    Ok(value)
}

/// Immutable trigger terms survive resizing and conversion to a market order.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BracketExit {
    pub id: ClientOrderId,
    pub init_id: UUID4,
    kind: OrderType,
    trigger: Price,
    trigger_type: Option<TriggerType>,
    emulation: TriggerType,
}

impl BracketExit {
    pub(crate) fn from_order(order: &OrderAny) -> anyhow::Result<Self> {
        let init = order.init_event();
        Ok(Self {
            id: init.client_order_id,
            init_id: init.event_id,
            kind: init.order_type,
            trigger: init.trigger_price.context("missing bracket trigger")?,
            trigger_type: init.trigger_type,
            emulation: init
                .emulation_trigger
                .context("missing bracket emulation")?,
        })
    }
}

/// Native identities removed from the cash entry before broker dispatch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BracketSubmission {
    pub list: OrderListId,
    pub exits: [BracketExit; 2],
    pub event: OrderSubmitted,
}

impl BracketSubmission {
    fn contains_price(&self, price: Decimal) -> bool {
        self.exits.iter().all(|exit| match exit.kind {
            OrderType::StopMarket => exit.trigger.as_decimal() < price,
            OrderType::MarketIfTouched => price < exit.trigger.as_decimal(),
            _ => false,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct RepriceBook {
    // Older books were only admitted by the sandbox.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    account_id: Option<AccountId>,
    // Replacements have no submission event of their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    release_id: Option<UUID4>,
    // Journal order is deterministic. A successor must replace exactly one
    // request in the inventory observed before this dispatch.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    peers: Vec<UUID4>,
    target: UUID4,
    quote: QuoteTick,
    checked_at: UnixNanos,
    max_age_ns: u64,
}

// Keep the custody identity and the price grid even when the symbol and
// published terms identifier survive a broker listing change.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ListingDetails {
    position_uid: String,
    increment: Decimal,
}

impl ListingDetails {
    pub(crate) fn position_uid(&self) -> &str {
        &self.position_uid
    }

    pub(crate) fn capture(item: &VerifiedInstrument) -> Self {
        Self {
            position_uid: item.manifest.position_uid.clone(),
            increment: item.min_price_increment,
        }
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        segment(&self.position_uid)?;
        anyhow::ensure!(
            self.increment > Decimal::ZERO,
            "invalid retained price grid"
        );
        Ok(())
    }
}

// These clocks constrain a new broker mutation only. A retained request
// remains usable for reconciliation and cancellation after they expire.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct DispatchWindow {
    observed_at: UnixNanos,
    metadata_age_ns: u64,
    effective_to: Option<UnixNanos>,
}

// A trailing order can change while held. Keep both initializations and
// the actual release, without copying an unbounded stream of price updates.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DerivativeRelease {
    pub(crate) original: OrderInitialized,
    pub(crate) limit: OrderInitialized,
    pub(crate) release: OrderReleased,
}

impl DerivativeRelease {
    pub(crate) fn capture(order: &OrderAny) -> anyhow::Result<Box<Self>> {
        let [
            OrderEventAny::Initialized(original),
            ..,
            OrderEventAny::Initialized(limit),
            OrderEventAny::Released(release),
        ] = order.events_ref()
        else {
            anyhow::bail!("missing derivative trigger history");
        };
        Ok(Box::new(Self {
            original: original.clone(),
            limit: limit.clone(),
            release: *release,
        }))
    }

    pub(crate) fn verify_route(&self) -> anyhow::Result<()> {
        let release = &self.release;
        anyhow::ensure!(
            self.original.emulation_trigger.is_some()
                && self.limit.emulation_trigger.is_none()
                && self.original.event_id != self.limit.event_id
                && self.original.ts_init <= self.limit.ts_init
                && self.limit.ts_init <= release.ts_init
                && release.event_id != self.original.event_id
                && release.event_id != self.limit.event_id
                && [&self.original, &self.limit].iter().all(|init| {
                    init.trader_id == release.trader_id
                        && init.strategy_id == release.strategy_id
                        && init.instrument_id == release.instrument_id
                        && init.client_order_id == release.client_order_id
                })
                && self.limit.trigger_instrument_id
                    == Some(
                        self.original
                            .trigger_instrument_id
                            .unwrap_or(release.instrument_id)
                    ),
            "derivative trigger route or chronology changed"
        );
        Ok(())
    }

    fn verify(&self, order: &PreparedOrder) -> anyhow::Result<()> {
        self.verify_route()?;
        let submitted = order
            .release_submission()
            .context("missing derivative release submission")?;
        let release = &self.release;
        anyhow::ensure!(
            matches!(
                order.family(),
                Some(InstrumentFamily::Future | InstrumentFamily::Option)
            ) && release.ts_init <= order.prepared_at()
                && release.trader_id == submitted.trader_id
                && release.strategy_id == submitted.strategy_id
                && release.instrument_id == submitted.instrument_id
                && release.client_order_id == submitted.client_order_id,
            "derivative trigger differs from submission"
        );
        crate::recovery::verify_release_terms(
            order,
            &self.original,
            &self.limit,
            release,
            submitted,
        )
    }
}

/// Immutable prepared request. Native units are distinct from broker lots.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedOrder {
    account: String,
    request_id: UUID4,
    client_order_id: ClientOrderId,
    instrument: InstrumentId,
    uid: String,
    terms_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) listing: Option<Box<ListingDetails>>,
    side: OrderSide,
    instruction: OrderInstruction,
    lots: i64,
    lot_size: u32,
    // Older journals stored only the quote convention, shared by several families.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    family: Option<InstrumentFamily>,
    price_unit: PriceUnit,
    native_price: Option<Decimal>,
    price_precision: u8,
    size_precision: u8,
    price_nanos: Option<i128>,
    prepared_at: UnixNanos,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dispatch_window: Option<Box<DispatchWindow>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    production_bond_nominal: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    floating_bond_contract: Option<Box<str>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    production_delivery_nominal: Option<Decimal>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    futures_tick: Option<Box<FuturesTick>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    release_submission: Option<Box<OrderSubmitted>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) derivative_release: Option<Box<DerivativeRelease>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    direct_submission: Option<Box<OrderSubmitted>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reprice_book: Option<Box<RepriceBook>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) bracket_submission: Option<Box<BracketSubmission>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    list_submission: Option<Box<(OrderListId, OrderSubmitted)>>,
    // The first request durably identifies later members before any RPC.
    // Store their initialization and broker request IDs in dispatch order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) list_tail: Vec<(ClientOrderId, UUID4, UUID4)>,
    // A sell adds short exposure, a buy covers it. Never reinterpret a
    // request on restart from the current (possibly already filled) position.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) short_strategy: Option<StrategyId>,
    // Local routing proof only. T-Bank has no reduce-only wire field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) reduction: Option<(StrategyId, PositionId)>,
}

fn pow(n: u32) -> anyhow::Result<i128> {
    10_i128.checked_pow(n).context("decimal scale overflow")
}

fn gcd(mut a: u128, mut b: u128) -> u128 {
    while b != 0 {
        (a, b) = (b, a % b);
    }
    a
}

// Exact division at a declared decimal scale. Cancel factors before multiplying.
fn ratio(value: Decimal, divisor: Decimal, scale: u32) -> anyhow::Result<i128> {
    anyhow::ensure!(divisor > Decimal::ZERO, "nonpositive divisor");

    if value.is_zero() {
        return Ok(0);
    }
    let mut numerator = [
        value.mantissa().unsigned_abs(),
        pow(divisor.scale())?.unsigned_abs(),
        pow(scale)?.unsigned_abs(),
    ];
    let mut denominator = [
        divisor.mantissa().unsigned_abs(),
        pow(value.scale())?.unsigned_abs(),
    ];

    for n in &mut numerator {
        for d in &mut denominator {
            let factor = gcd(*n, *d);
            *n /= factor;
            *d /= factor;
        }
    }
    anyhow::ensure!(denominator == [1, 1], "value is not exactly representable");
    let absolute = numerator
        .into_iter()
        .try_fold(1_u128, |a, b| a.checked_mul(b).context("integer overflow"))?;
    let result = i128::try_from(absolute)?;
    Ok(if value.is_sign_negative() {
        -result
    } else {
        result
    })
}

fn wire_price(nanos: i128) -> anyhow::Result<Value> {
    let units = i64::try_from(nanos / 1_000_000_000)?;
    let nano = i32::try_from(nanos % 1_000_000_000)?;
    Ok(json!({"units": units.to_string(), "nano": nano}))
}

impl VerifiedInstrument {
    pub(crate) fn require_order_side(&self, side: OrderSide) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.api_trade_available
                && match side {
                    OrderSide::Buy => self.buy_available,
                    OrderSide::Sell => self.sell_available,
                },
            "broker metadata does not admit direction"
        );
        Ok(())
    }
}

impl PreparedOrder {
    /// Prepare a single order from a currently verified broker instrument and dated terms.
    /// The caller must separately authorize cash, position, margin and freshness.
    ///
    /// # Errors
    /// Returns an error if it encounters mismatched terms, unsupported instructions, fractional
    /// lots, off-grid prices, unrepresentable nanounits and unavailable broker permissions.
    #[expect(clippy::too_many_arguments)]
    pub fn prepare(
        account: &str,
        request_id: UUID4,
        client_order_id: ClientOrderId,
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
        side: OrderSide,
        instruction: OrderInstruction,
        quantity: Decimal,
        price: Option<Decimal>,
        at: UnixNanos,
        max_metadata_age_ns: u64,
    ) -> anyhow::Result<Self> {
        segment(account)?;
        anyhow::ensure!(
            terms.id == verified.terms_id
                && terms.instrument == verified.manifest.mapping.instrument
                && terms.available_at <= at
                && terms.effective_from <= at
                && terms.effective_to.is_none_or(|end| at < end),
            "current terms mismatch"
        );
        anyhow::ensure!(
            max_metadata_age_ns > 0
                && verified.observed_at <= at
                && at.as_u64() - verified.observed_at.as_u64() <= max_metadata_age_ns,
            "stale broker metadata"
        );
        verified.require_order_side(side)?;
        terms.money.validate()?;
        let family = verified.manifest.family;
        anyhow::ensure!(
            Decimal::from(verified.manifest.mapping.lot_size) == terms.money.lot_size
                && verified.min_price_increment == terms.money.price_increment,
            "instrument economics changed"
        );
        anyhow::ensure!(quantity > Decimal::ZERO, "order quantity must be positive");
        ratio(quantity, terms.money.quantity_increment, 0)?;
        let lots = i64::try_from(ratio(quantity, terms.money.lot_size, 0)?)?;
        anyhow::ensure!(lots > 0, "order requires positive integral lots");
        let (unit, divisor) = match (family, terms.money.quotation) {
            (
                InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Option,
                QuoteConvention::CurrencyPerUnit,
            ) => (PriceUnit::Currency, Decimal::ONE),
            (
                InstrumentFamily::Currency,
                QuoteConvention::CurrencyPerQuoteNominal { quote_nominal },
            ) => (PriceUnit::Currency, quote_nominal),
            (InstrumentFamily::Bond, QuoteConvention::CleanPercent { nominal, .. })
                if nominal > Decimal::ZERO =>
            {
                (PriceUnit::Points, Decimal::ONE)
            }
            (InstrumentFamily::Future, QuoteConvention::Points { .. }) => {
                (PriceUnit::Points, Decimal::ONE)
            }
            _ => anyhow::bail!("unsupported order quotation convention"),
        };
        let nanos = match (instruction, price) {
            (OrderInstruction::Market, None) => {
                instruction.check_family(family)?;
                None
            }
            (OrderInstruction::Market, Some(_)) | (_, None) => {
                anyhow::bail!("order price/instruction mismatch")
            }
            (kind, Some(price)) => {
                kind.check_family(family)?;
                kind.check_submission_day(at)?;
                anyhow::ensure!(
                    price > Decimal::ZERO || family == InstrumentFamily::Future,
                    "nonpositive security price"
                );
                ratio(price, terms.money.price_increment, 0)?;
                let nanos = ratio(price, divisor, 9)?;
                wire_price(nanos)?;
                Some(nanos)
            }
        };
        let result = Self {
            account: account.to_owned(),
            request_id,
            client_order_id,
            instrument: terms.instrument,
            uid: verified.manifest.mapping.uid.clone(),
            terms_id: terms.id.clone(),
            listing: Some(Box::new(ListingDetails::capture(verified))),
            side,
            instruction,
            lots,
            lot_size: verified.manifest.mapping.lot_size,
            family: Some(family),
            price_unit: unit,
            native_price: price,
            price_precision: verified.manifest.mapping.price_precision,
            size_precision: verified.manifest.mapping.size_precision,
            price_nanos: nanos,
            prepared_at: at,
            dispatch_window: Some(Box::new(DispatchWindow {
                observed_at: verified.observed_at,
                metadata_age_ns: max_metadata_age_ns,
                effective_to: terms.effective_to,
            })),
            production_bond_nominal: None,
            floating_bond_contract: verified.floating_bond_contract()?,
            production_delivery_nominal: None,
            futures_tick: (family == InstrumentFamily::Future)
                .then(|| FuturesTick::from_terms(terms).map(Box::new))
                .transpose()?,
            release_submission: None,
            derivative_release: None,
            list_submission: None,
            direct_submission: None,
            reprice_book: None,
            bracket_submission: None,
            short_strategy: None,
            list_tail: Vec::new(),
            reduction: None,
        };
        result.validate()?;
        Ok(result)
    }

    /// Translate a standard Nautilus command without weakening unsupported semantics.
    /// No broker call or account/risk authorization is performed.
    pub fn from_command(
        account: &str,
        command: &SubmitOrder,
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        let instruction = Self::check_command(command, terms.instrument, at)?;
        let init = &command.order_init;
        Self::prepare(
            account,
            command.command_id,
            command.client_order_id,
            verified,
            terms,
            init.order_side,
            instruction,
            init.quantity.as_decimal(),
            init.price.map(|p| p.as_decimal()),
            at,
            max_age_ns,
        )
    }

    pub(crate) fn check_command(
        command: &SubmitOrder,
        instrument: InstrumentId,
        at: UnixNanos,
    ) -> anyhow::Result<OrderInstruction> {
        let init = &command.order_init;
        anyhow::ensure!(
            command.instrument_id == init.instrument_id
                && command.client_order_id == init.client_order_id
                && command.trader_id == init.trader_id
                && command.strategy_id == init.strategy_id
                && command.instrument_id == instrument,
            "command/order identity mismatch"
        );
        anyhow::ensure!(
            command.ts_init <= at
                && command.params.is_none()
                && command.exec_algorithm_id.is_none()
                && command.position_id.is_none()
                && init.order_list_id.is_none(),
            "unsupported native order instructions"
        );
        Self::check_instruction(init)
    }

    pub(crate) fn check_instruction(init: &OrderInitialized) -> anyhow::Result<OrderInstruction> {
        anyhow::ensure!(
            !init.reconciliation
                && !init.post_only
                && !init.reduce_only
                && !init.quote_quantity
                && init.activation_price.is_none()
                && init.trigger_price.is_none()
                && init.trigger_type.is_none()
                && init.limit_offset.is_none()
                && init.trailing_offset.is_none()
                && init.trailing_offset_type.is_none()
                && init.expire_time.is_none()
                && init.display_qty.is_none()
                && init.emulation_trigger.is_none()
                && init.trigger_instrument_id.is_none()
                && init.contingency_type.is_none()
                && init.linked_order_ids.as_ref().is_none_or(Vec::is_empty)
                && init.parent_order_id.is_none()
                && init.exec_algorithm_id.is_none()
                && init.exec_algorithm_params.is_none()
                && init.exec_spawn_id.is_none(),
            "unsupported native order instructions"
        );
        OrderInstruction::from_native(init.order_type, init.time_in_force)
    }

    /// Broker instrument family, absent for requests from earlier journals.
    #[must_use]
    pub const fn family(&self) -> Option<InstrumentFamily> {
        self.family
    }

    pub(crate) fn dispatch_time_left(
        &self,
        at: UnixNanos,
        max_age_ns: u64,
        book: Option<&TermsBook>,
    ) -> anyhow::Result<Duration> {
        let window = self
            .dispatch_window
            .as_deref()
            .context("missing order dispatch window")?;
        let prepared = command_time_left(self.prepared_at, at, max_age_ns)?;
        let metadata = command_time_left(
            window.observed_at,
            at,
            window.metadata_age_ns.min(max_age_ns),
        )?;
        anyhow::ensure!(
            window.observed_at <= self.prepared_at
                && window.effective_to.is_none_or(|end| at < end),
            "expired order terms"
        );

        if let Some(book) = book {
            let current = book.resolve(self.instrument, at, at)?;
            anyhow::ensure!(
                current.id == self.terms_id,
                "order terms changed before dispatch"
            );
        }
        self.instruction.check_submission_day(at)?;
        let remaining = prepared.min(metadata);
        Ok(window.effective_to.map_or(remaining, |end| {
            remaining.min(Duration::from_nanos(end.as_u64() - at.as_u64()))
        }))
    }

    pub(crate) fn matches_contract(&self, position_uid: &str, increment: Decimal) -> bool {
        self.listing.as_ref().is_none_or(|details| {
            details.position_uid == position_uid && details.increment == increment
        })
    }

    pub(crate) fn matches_listing(&self, item: &VerifiedInstrument) -> bool {
        let mapping = &item.manifest.mapping;
        self.instrument == mapping.instrument
            && self.uid == mapping.uid
            && ((self.production_bond_nominal.is_none() && self.floating_bond_contract.is_none())
                || item
                    .floating_bond_contract()
                    .is_ok_and(|contract| contract == self.floating_bond_contract))
            && self.matches_contract(&item.manifest.position_uid, item.min_price_increment)
            && self.listing.as_ref().is_none_or(|_| {
                self.lot_size == mapping.lot_size
                    && self.price_precision == mapping.price_precision
                    && self.size_precision == mapping.size_precision
            })
            && self
                .family
                .is_none_or(|family| family == item.manifest.family)
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        segment(&self.account)?;

        if let Some(contract) = &self.floating_bond_contract {
            anyhow::ensure!(
                self.family == Some(InstrumentFamily::Bond)
                    && contract.len() == 64
                    && contract.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "invalid retained floating bond contract"
            );
        }

        if let Some(details) = &self.listing {
            details.validate()?;
            if let Some(price) = self.native_price {
                ratio(price, details.increment, 0)?;
            }
        }

        if let Some(family) = self.family {
            let points = matches!(family, InstrumentFamily::Future | InstrumentFamily::Bond);
            anyhow::ensure!(
                points == (self.price_unit == PriceUnit::Points)
                    && self.has_futures_tick() == (family == InstrumentFamily::Future)
                    && (self.production_bond_nominal.is_none() || family == InstrumentFamily::Bond)
                    && (self.production_delivery_nominal.is_none()
                        || family == InstrumentFamily::Currency)
                    && (self.instruction != OrderInstruction::Market
                        || matches!(family, InstrumentFamily::Share | InstrumentFamily::Fund))
                    && (self.instruction != OrderInstruction::LimitFok
                        || !matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)),
                "retained order family conflicts with quotation or instruction"
            );
        }
        segment(&self.uid)?;
        anyhow::ensure!(
            !self.terms_id.is_empty() && self.lots > 0 && self.lot_size > 0,
            "invalid retained order"
        );
        anyhow::ensure!(
            (self.instruction == OrderInstruction::Market) == self.price_nanos.is_none(),
            "retained instruction/price mismatch"
        );

        if let Some(nanos) = self.price_nanos {
            wire_price(nanos)?;
        }

        if let Some(nominal) = self.production_delivery_nominal {
            anyhow::ensure!(
                nominal > Decimal::ZERO
                    && nominal.is_integer()
                    && self.price_unit == PriceUnit::Currency
                    && self.instruction.is_immediate_limit()
                    && self.price_nanos
                        == Some(ratio(
                            self.native_price.context("missing delivery price")?,
                            nominal,
                            9
                        )?)
                    && self.production_bond_nominal.is_none()
                    && self.futures_tick.is_none()
                    && self.short_strategy.is_none()
                    && self.release_submission.is_none()
                    && self.list_submission.is_none()
                    && self.bracket_submission.is_none()
                    && self.direct_submission().is_none_or(|event| event
                        .account_id
                        .as_str()
                        .starts_with("TBANK_PRODUCTION-")),
                "invalid retained production delivery order"
            );
        }

        if let Some(strategy) = self.short_strategy {
            anyhow::ensure!(
                self.has_futures_tick()
                    && !strategy.is_external()
                    && self
                        .reduction
                        .is_none_or(|(owner, _)| owner == strategy && self.side == OrderSide::Buy)
                    && self
                        .list_submission()
                        .is_none_or(|(_, event)| event.strategy_id == strategy),
                "invalid retained short futures intent"
            );
        } else {
            anyhow::ensure!(
                self.reduction.is_none() || self.side == OrderSide::Sell,
                "invalid retained cash reduction"
            );
        }

        if !self.list_tail.is_empty() {
            let mut ids = HashSet::from([self.client_order_id]);
            let mut requests = HashSet::from([self.request_id]);
            let mut initializations = HashSet::new();
            let (_, event) = self
                .list_submission()
                .context("missing list head submission")?;
            initializations.insert(
                event
                    .causation_id
                    .context("missing list head initialization")?,
            );

            for &(id, init, request) in &self.list_tail {
                anyhow::ensure!(
                    ids.insert(id) && initializations.insert(init) && requests.insert(request),
                    "duplicate retained list member"
                );
            }
        }

        if let Some(entry) = &self.bracket_submission {
            let [first, second] = entry.exits;
            let (stop, take) = if first.kind == OrderType::StopMarket {
                (first, second)
            } else {
                (second, first)
            };
            anyhow::ensure!(
                matches!(
                    self.instruction,
                    OrderInstruction::Market | OrderInstruction::LimitDay
                ) && self
                    .native_price
                    .is_none_or(|price| entry.contains_price(price))
                    && self.price_unit == PriceUnit::Currency
                    && self.side == OrderSide::Buy
                    && self.direct_submission.is_none()
                    && self.list_submission.is_none()
                    && self.reduction.is_none()
                    && self.short_strategy.is_none()
                    && stop.kind == OrderType::StopMarket
                    && take.kind == OrderType::MarketIfTouched
                    && stop.trigger.is_positive()
                    && stop.trigger < take.trigger
                    && first.id != second.id
                    && first.id != self.client_order_id
                    && second.id != self.client_order_id
                    && first.init_id != second.init_id
                    && entry
                        .event
                        .causation_id
                        .is_some_and(|id| id != first.init_id && id != second.init_id),
                "invalid retained cash bracket"
            );
        }

        if let Some(event) = self.direct_submission() {
            anyhow::ensure!(
                self.list_submission.is_none()
                    && (self.instruction != OrderInstruction::Market
                        || self.price_unit == PriceUnit::Currency)
                    && (self.instruction != OrderInstruction::LimitFok || !self.has_futures_tick())
                    && self
                        .short_strategy
                        .is_none_or(|owner| owner == event.strategy_id)
                    && self
                        .reduction
                        .is_none_or(|(owner, _)| owner == event.strategy_id),
                "invalid retained direct submission"
            );
        }

        let production_trigger = self.derivative_release.is_some()
            && self.release_submission().is_some_and(|event| {
                Environment::Production
                    .account_id(&self.account)
                    .is_ok_and(|id| id == event.account_id)
            });

        if let Some(event) = self
            .direct_submission()
            .or_else(|| self.release_submission().filter(|_| production_trigger))
            .or_else(|| self.list_submission().map(|(_, event)| event))
            .or_else(|| self.bracket_submission.as_ref().map(|entry| entry.event))
        {
            let contract = matches!(
                self.family,
                Some(InstrumentFamily::Future | InstrumentFamily::Option)
            );
            let production_limit = if contract {
                self.contract_submission().is_some()
                    && matches!(
                        self.instruction,
                        OrderInstruction::LimitDay | OrderInstruction::LimitIoc
                    )
                    && match self.reduction {
                        None => self.side == OrderSide::Buy,
                        Some((strategy, target)) => {
                            self.side == OrderSide::Sell
                                && self.instruction == OrderInstruction::LimitIoc
                                && !strategy.is_external()
                                && target
                                    == nautilus_common::cache::netting_position_id(
                                        self.instrument,
                                        strategy,
                                    )
                        }
                    }
                    && self.listing.is_some()
                    && self.native_price.is_some_and(|price| {
                        (self.has_futures_tick() || price > Decimal::ZERO)
                            && ratio(price, Decimal::ONE, 9)
                                .is_ok_and(|value| Some(value) == self.price_nanos)
                    })
            } else {
                (self.direct_submission.is_some()
                    || self.list_submission.is_some()
                        && self.price_unit == PriceUnit::Currency
                        && self.production_bond_nominal.is_none())
                    && (self.instruction == OrderInstruction::LimitDay
                        || self.is_cash_immediate_limit())
                    && (self.price_unit == PriceUnit::Currency
                        || self.production_bond_nominal.is_some())
            };
            anyhow::ensure!(
                (self.release_submission.is_none()
                    || production_trigger
                        && self.direct_submission.is_none()
                        && self.list_submission.is_none()
                        && self.bracket_submission.is_none())
                    && (self.list_submission.is_none()
                        || (self.reduction.is_none()
                            && self.instruction == OrderInstruction::LimitDay))
                    && (event.account_id == Environment::Sandbox.account_id(&self.account)?
                        || (production_limit
                            && event.account_id
                                == Environment::Production.account_id(&self.account)?
                            && self.short_strategy.is_none()))
                    && event.client_order_id == self.client_order_id
                    && event.instrument_id == self.instrument
                    && event.ts_event == event.ts_init
                    && event.ts_event >= self.prepared_at
                    && event.causation_id.is_some_and(|id| id != event.event_id),
                "invalid retained submission"
            );
        }

        if let Some(trigger) = &self.derivative_release {
            trigger.verify(self)?;
        }

        if let Some(event) = &self.release_submission {
            anyhow::ensure!(
                event.client_order_id == self.client_order_id
                    && event.instrument_id == self.instrument
                    && event.account_id.get_issuers_id() == self.account
                    && event.ts_event == event.ts_init
                    && event.ts_event >= self.prepared_at
                    && event.causation_id.is_some_and(|id| id != event.event_id),
                "invalid retained release submission"
            );
        }

        if let Some(tick) = &self.futures_tick {
            let price = self.native_price.context("missing futures limit")?;
            anyhow::ensure!(
                self.price_unit == PriceUnit::Points
                    && self.production_bond_nominal.is_none()
                    && self.price_nanos == Some(ratio(price, Decimal::ONE, 9)?)
                    && tick.points(tick.notional(price)?)? == price,
                "invalid retained futures quotation"
            );
        }

        if let Some(nominal) = self.production_bond_nominal {
            anyhow::ensure!(
                nominal > Decimal::ZERO
                    && self.price_unit == PriceUnit::Points
                    && self.price_nanos
                        == Some(ratio(
                            self.native_price.context("missing bond quote")?,
                            Decimal::ONE,
                            9
                        )?)
                    && self.cash_price_nanos()?.is_some_and(|price| price > 0)
                    && self.instruction == OrderInstruction::LimitDay
                    && self.lot_size == 1,
                "production bond requires a day limit and one security per lot"
            );
        }
        Ok(())
    }

    // Construct the exact event once. Journal admission precedes both its
    // publication and the broker RPC, so a failed callback cannot imply a fill.
    pub(crate) fn submission_event(
        &mut self,
        command: &SubmitOrder,
        account: AccountId,
        release_id: Option<UUID4>,
        at: UnixNanos,
    ) -> OrderSubmitted {
        let mut event = OrderSubmitted::new(
            command.trader_id,
            command.strategy_id,
            command.instrument_id,
            command.client_order_id,
            account,
            UUID4::new(),
            at,
            at,
            None,
        );

        if release_id.is_none()
            && let Some(list_id) = command.order_init.order_list_id
        {
            event.causation_id = Some(command.order_init.event_id);
            self.list_submission = Some(Box::new((list_id, event)));
            return event;
        }
        event.causation_id = release_id;
        self.release_submission = release_id.map(|_| Box::new(event));
        event
    }

    pub(crate) fn initial_submission_event(
        &mut self,
        command: &SubmitOrder,
        account: AccountId,
        release_id: Option<UUID4>,
        at: UnixNanos,
    ) -> OrderSubmitted {
        let mut event = self.submission_event(command, account, release_id, at);
        if release_id.is_none() && command.order_init.order_list_id.is_none() {
            event.causation_id = Some(command.order_init.event_id);
            self.direct_submission = Some(Box::new(event));
        }
        event
    }

    pub(crate) fn retained_event(
        &self,
        order: &OrderAny,
    ) -> anyhow::Result<Option<OrderSubmitted>> {
        let (list_id, event) = match (self.list_submission(), self.direct_submission()) {
            (Some((list, event)), None) => (Some(list), event),
            (None, Some(event)) => (None, event),
            (None, None) => match &self.bracket_submission {
                Some(entry) => (Some(entry.list), entry.event),
                None => return Ok(None),
            },
            _ => anyhow::bail!("ambiguous retained submission"),
        };
        let init = order.init_event();
        let (kind, tif) = self.instruction.native_type();
        let initialized = order.status() == OrderStatus::Initialized
            && order.events_ref().len() == 1
            && order.account_id().is_none()
            && order.venue_order_id().is_none();
        let submitted = order.events_ref().get(1) == Some(&OrderEventAny::Submitted(event))
            && order.account_id() == Some(event.account_id);
        anyhow::ensure!(
            (initialized || submitted)
                && order.order_list_id() == list_id
                && init.order_list_id == list_id
                && init.order_side == self.side()
                && init.quantity.as_decimal() == Decimal::from(self.native_units(self.lots())?)
                && init.price.map(|price| price.as_decimal()) == self.native_price()
                && !init.post_only
                && !init.quote_quantity
                && !init.reconciliation
                && init.emulation_trigger.is_none()
                && Some(order.init_id()) == event.causation_id
                && order.trader_id() == event.trader_id
                && order.strategy_id() == event.strategy_id
                && order.instrument_id() == event.instrument_id
                && order.client_order_id() == event.client_order_id
                && order.order_type() == kind
                && order.time_in_force() == tif
                && order.parent_order_id().is_none()
                && match &self.bracket_submission {
                    Some(entry) =>
                        order.contingency_type() == Some(ContingencyType::Oto)
                            && order.linked_order_ids()
                                == Some(&entry.exits.map(|exit| exit.id)[..]),
                    None =>
                        order.contingency_type().is_none()
                            && order.linked_order_ids().is_none_or(<[_]>::is_empty),
                }
                && order.emulation_trigger().is_none()
                && order.is_reduce_only() == self.reduction.is_some()
                && order.exec_algorithm_id().is_none(),
            "native order differs from retained submission"
        );
        Ok(Some(event))
    }

    pub(crate) fn is_new_cash_day_limit(&self, raw: &Value) -> bool {
        self.instruction == OrderInstruction::LimitDay
            && matches!(
                self.family,
                Some(InstrumentFamily::Share | InstrumentFamily::Fund)
            )
            && raw["executionReportStatus"] == "EXECUTION_REPORT_STATUS_NEW"
    }

    pub(crate) fn is_cash_immediate_limit(&self) -> bool {
        self.instruction.is_immediate_limit() && self.is_cash_limit_submission()
    }

    pub(crate) fn is_cash_limit_submission(&self) -> bool {
        (self.instruction == OrderInstruction::LimitDay || self.instruction.is_immediate_limit())
            && (self.direct_submission.is_some() != self.release_submission.is_some())
            && self.price_unit == PriceUnit::Currency
            && self.family != Some(InstrumentFamily::Option)
            && self.production_bond_nominal.is_none()
            && self.short_strategy.is_none()
    }

    pub(crate) fn verify_immediate_limit(
        &self,
        raw: &Value,
        environment: Environment,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.is_cash_immediate_limit() && self.instruction.matches_reported_time_in_force(raw),
            "broker immediate limit instruction mismatch"
        );
        let price = Self::reported_cash_price(raw)?;
        let limit = self.price_nanos.context("missing immediate cash limit")?;
        if price == limit {
            return Ok(());
        }

        // The sandbox can echo the execution price instead of the submitted
        // limit. Preserve the journal limit and require an independent total
        // for the executed units. Operations still verifies each trade.
        let executed = integer(&raw["lotsExecuted"])?;
        let terminal = match raw["executionReportStatus"].as_str() {
            Some("EXECUTION_REPORT_STATUS_FILL") => executed == self.lots,
            Some("EXECUTION_REPORT_STATUS_CANCELLED") => {
                self.instruction == OrderInstruction::LimitIoc && executed < self.lots
            }
            _ => false,
        };
        anyhow::ensure!(
            environment == Environment::Sandbox
                && terminal
                && executed > 0
                && price > 0
                && match self.side {
                    OrderSide::Buy => price < limit,
                    OrderSide::Sell => price > limit,
                },
            "broker immediate price differs from durable intent"
        );
        let total: WireMoney = serde_json::from_value(raw["executedOrderPrice"].clone())?;
        let total = total.exact()?;
        anyhow::ensure!(
            total.currency == Currency::RUB()
                && price.checked_mul(i128::from(self.native_units(executed)?))
                    == Some(total.amount_nanos),
            "sandbox immediate price disagrees with executed amount"
        );
        Ok(())
    }

    pub(crate) fn direct_submission(&self) -> Option<OrderSubmitted> {
        self.direct_submission.as_deref().copied()
    }

    pub(crate) fn contract_submission(&self) -> Option<OrderSubmitted> {
        self.direct_submission().or_else(|| {
            let trigger = self.derivative_release.as_ref()?;

            if !self.is_derivative_release() || trigger.verify(self).is_err() {
                return None;
            }
            self.release_submission()
        })
    }

    pub(crate) fn list_submission(&self) -> Option<(OrderListId, OrderSubmitted)> {
        self.list_submission.as_deref().copied()
    }

    pub(crate) fn release_submission(&self) -> Option<OrderSubmitted> {
        self.release_submission.as_deref().copied()
    }

    pub(crate) fn with_production_bond_nominal(mut self, nominal: Decimal) -> anyhow::Result<Self> {
        self.production_bond_nominal = Some(nominal);
        self.validate()?;
        Ok(self)
    }

    pub(crate) const fn production_bond_nominal(&self) -> Option<Decimal> {
        self.production_bond_nominal
    }

    pub(crate) fn cash_limit(&self) -> anyhow::Result<Option<Value>> {
        self.cash_price_nanos()?.map(wire_price).transpose()
    }

    // GetMaxLots takes a price per security without a priceType. Use the
    // clean monetary value, independent of order size, fees and accrued interest.
    pub(crate) fn class_unit_limit(&self, terms: &DatedTerms) -> anyhow::Result<Value> {
        use nautilus_model::financial::QuantityUnit;

        self.validate()?;
        anyhow::ensure!(
            self.instrument == terms.instrument
                && self.terms_id == terms.id
                && terms.money.lot_size == Decimal::from(self.lot_size)
                && terms.money.currency == Currency::RUB(),
            "class lot limit terms differ from order"
        );

        if self.has_futures_tick()
            || matches!(terms.money.quotation, QuoteConvention::Points { .. })
        {
            self.verify_futures_tick(terms)?;
        }
        let price = self.native_price.context("missing class limit price")?;
        let amount = terms
            .money
            .consideration(price, Decimal::ONE, QuantityUnit::Lots)?;
        let units = i128::from(self.lot_size);
        anyhow::ensure!(
            amount.amount_nanos % units == 0,
            "inexact monetary price per security"
        );
        wire_price(amount.amount_nanos / units)
    }

    pub(crate) fn cash_price_nanos(&self) -> anyhow::Result<Option<i128>> {
        let Some(nominal) = self.production_bond_nominal else {
            return Ok(self.price_nanos);
        };
        let clean = self
            .native_price
            .context("bond limit missing")?
            .checked_mul(nominal)
            .and_then(|amount| amount.checked_div(Decimal::from(100)))
            .context("bond limit cash conversion failed")?;
        Ok(Some(ratio(clean, Decimal::ONE, 9)?))
    }

    pub(crate) fn opens_short(&self) -> bool {
        self.short_strategy.is_some() && self.side == OrderSide::Sell
    }

    pub(crate) fn covers_short(&self) -> bool {
        self.short_strategy.is_some() && self.side == OrderSide::Buy
    }

    pub(crate) fn has_futures_tick(&self) -> bool {
        self.futures_tick.is_some()
    }

    pub(crate) fn verify_futures_tick(&self, terms: &DatedTerms) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.futures_tick.as_deref() == Some(&FuturesTick::from_terms(terms)?),
            "futures tick changed or missing from retained request"
        );
        Ok(())
    }

    pub(crate) fn bind_production_delivery(
        &mut self,
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
    ) -> anyhow::Result<()> {
        let QuoteConvention::CurrencyPerQuoteNominal { quote_nominal } = terms.money.quotation
        else {
            anyhow::bail!("missing delivery quotation");
        };
        self.class_unit_limit(terms)?;
        self.production_delivery_nominal = Some(quote_nominal);
        self.verify_production_delivery(verified)
    }

    pub(crate) const fn production_delivery_nominal(&self) -> Option<Decimal> {
        self.production_delivery_nominal
    }

    pub(crate) fn is_production_delivery(&self) -> bool {
        self.production_delivery_nominal.is_some()
    }

    pub(crate) fn verify_production_delivery(
        &self,
        verified: &VerifiedInstrument,
    ) -> anyhow::Result<()> {
        self.validate()?;
        let mapping = &verified.manifest.mapping;
        let asset = crate::accounts::delivery_asset(verified)?;
        let nominal =
            crate::live_instruments::money(&verified.source["instrument"]["nominal"], asset)?;
        anyhow::ensure!(
            self.production_delivery_nominal == Some(nominal)
                && mapping.instrument == self.instrument
                && mapping.uid == self.uid
                && mapping.lot_size == self.lot_size
                && mapping.size_precision == self.size_precision
                && mapping.price_precision == self.price_precision,
            "production delivery listing or nominal changed"
        );
        Ok(())
    }

    pub(crate) fn contract_stage_price(
        &self,
        nanos: i128,
        tick_value: Decimal,
    ) -> anyhow::Result<ExactMoney> {
        if let Some(tick) = &self.futures_tick {
            anyhow::ensure!(
                tick.value.amount_nanos == ratio(tick_value, Decimal::ONE, 9)?,
                "historical futures tick differs from admission"
            );
            return tick.notional(Decimal::try_from_i128_with_scale(nanos, 9)?);
        }
        anyhow::ensure!(
            self.family == Some(InstrumentFamily::Option),
            "missing futures tick"
        );
        Ok(ExactMoney {
            currency: Currency::RUB(),
            amount_nanos: nanos,
        })
    }

    pub(crate) fn native_stage_quote(&self, price: ExactMoney) -> anyhow::Result<Decimal> {
        if let Some(tick) = &self.futures_tick {
            return tick.points(price);
        }
        let clean = Decimal::try_from_i128_with_scale(price.amount_nanos, 9)?;

        if let Some(nominal) = self.production_delivery_nominal {
            anyhow::ensure!(
                price.currency == Currency::RUB(),
                "delivery fill requires RUB"
            );
            return clean
                .checked_mul(nominal)
                .context("delivery fill quote overflow");
        }
        let Some(nominal) = self.production_bond_nominal else {
            return Ok(clean);
        };
        anyhow::ensure!(
            price.currency == Currency::RUB(),
            "production bond stage requires clean RUB"
        );
        clean
            .checked_mul(Decimal::from(100))
            .and_then(|amount| amount.checked_div(nominal))
            .context("bond execution quote conversion failed")
    }

    // A sparse response can supply just one trade. Check it against the
    // original contract now, before a later cumulative response or restart
    // can reuse its ID. Futures are stored in money, but limited in points.
    pub(crate) fn verify_derivative_execution(
        &self,
        observation: &BrokerOrderObservation,
        stages: &[BrokerFillStage],
    ) -> anyhow::Result<()> {
        // A legacy future without the monetary tick cannot be converted
        // to points here. Its terminal settlement still requires dated terms.
        if !self.has_futures_tick() && self.family != Some(InstrumentFamily::Option) {
            return Ok(());
        }
        // A working order may not yet have a fee. Never allocate a
        // cumulative estimate to individual trades.
        if let Some(fee) = observation.actual_commission {
            anyhow::ensure!(
                fee.currency == Currency::RUB()
                    && fee.amount_nanos >= 0
                    && (observation.lots_executed > 0 || fee.amount_nanos == 0),
                "invalid derivative execution commission"
            );
        }

        for stage in stages {
            self.verify_stage_quote(stage)?;
        }
        Ok(())
    }

    pub(crate) fn verify_stage_quote(&self, stage: &BrokerFillStage) -> anyhow::Result<()> {
        TradeId::new_checked(&stage.trade_id)?;
        let quote = self.native_stage_quote(stage.price)?;
        anyhow::ensure!(
            stage.price.currency == Currency::RUB()
                && (self.has_futures_tick() || quote > Decimal::ZERO)
                && self.listing.as_ref().is_none_or(|listing| {
                    quote.checked_rem(listing.increment) == Some(Decimal::ZERO)
                })
                && Price::from_decimal_dp(quote, self.price_precision)?.as_decimal() == quote,
            "invalid retained trade quotation"
        );

        if let Some(limit) = self.native_price {
            anyhow::ensure!(
                match self.side {
                    OrderSide::Buy => quote <= limit,
                    OrderSide::Sell => quote >= limit,
                },
                "trade outside submitted limit"
            );
        }
        Ok(())
    }

    pub(crate) fn private_stage_price_matches(
        &self,
        quote_nanos: i128,
        stage: &BrokerFillStage,
    ) -> bool {
        stage.price.amount_nanos == quote_nanos
            || self.production_bond_nominal.is_some()
                && self
                    .native_stage_quote(stage.price)
                    .and_then(|quote| ratio(quote, Decimal::ONE, 9))
                    .is_ok_and(|quote| quote == quote_nanos)
    }

    #[must_use]
    pub fn account(&self) -> &str {
        &self.account
    }
    #[must_use]
    pub const fn request_id(&self) -> UUID4 {
        self.request_id
    }
    #[must_use]
    pub const fn client_order_id(&self) -> ClientOrderId {
        self.client_order_id
    }
    #[must_use]
    pub const fn instrument(&self) -> InstrumentId {
        self.instrument
    }
    #[must_use]
    pub const fn prepared_at(&self) -> UnixNanos {
        self.prepared_at
    }
    #[must_use]
    pub const fn lots(&self) -> i64 {
        self.lots
    }
    #[must_use]
    pub const fn price_unit(&self) -> PriceUnit {
        self.price_unit
    }
    #[must_use]
    pub(crate) fn terms_id(&self) -> &str {
        &self.terms_id
    }
    pub(crate) fn uid(&self) -> &str {
        &self.uid
    }
    pub(crate) const fn side(&self) -> OrderSide {
        self.side
    }
    pub(crate) const fn instruction(&self) -> OrderInstruction {
        self.instruction
    }
    pub(crate) const fn native_price(&self) -> Option<Decimal> {
        self.native_price
    }
    pub(crate) const fn price_precision(&self) -> u8 {
        self.price_precision
    }
    pub(crate) const fn size_precision(&self) -> u8 {
        self.size_precision
    }
    pub(crate) fn native_units(&self, lots: i64) -> anyhow::Result<i64> {
        anyhow::ensure!(lots >= 0, "negative lots");
        lots.checked_mul(i64::from(self.lot_size))
            .context("native quantity overflow")
    }

    // A native instrument ID alone cannot establish title after a contract
    // change. Older journals may lack a position UID, but still carry terms.
    pub(crate) fn spot_holding<'a>(
        &self,
        snapshot: &'a crate::accounts::AccountObservation,
    ) -> anyhow::Result<Option<&'a crate::accounts::Holding>> {
        anyhow::ensure!(snapshot.account == self.account, "spot account mismatch");
        let mut rows = snapshot.holdings.iter().filter(|row| {
            row.instrument == self.instrument
                || row.uid == self.uid
                || self
                    .listing
                    .as_ref()
                    .is_some_and(|details| details.position_uid == row.position_uid)
        });
        let Some(row) = rows.next() else {
            return Ok(None);
        };
        anyhow::ensure!(
            rows.next().is_none()
                && row.instrument == self.instrument
                && row.uid == self.uid
                && row.terms_id == self.terms_id
                && self
                    .listing
                    .as_ref()
                    .is_none_or(|details| details.position_uid == row.position_uid)
                && row.unblocked >= 0
                && row.blocked >= 0
                && row.unblocked.checked_add(row.blocked) == Some(row.quantity),
            "invalid production cash holding"
        );
        Ok(Some(row))
    }

    pub(crate) fn remaining_spot_units(
        &self,
        observation: &BrokerOrderObservation,
        verified: &VerifiedInstrument,
    ) -> anyhow::Result<i64> {
        self.validate()?;
        observation.validate_retained(self)?;
        anyhow::ensure!(
            self.matches_listing(verified)
                && verified.manifest.mapping.lot_size == self.lot_size
                && verified.terms_id == self.terms_id,
            "active spot reservation instrument identity mismatch"
        );

        match (verified.manifest.family, self.production_bond_nominal) {
            (InstrumentFamily::Share | InstrumentFamily::Fund, None) => {}
            (InstrumentFamily::Bond, Some(nominal)) => {
                anyhow::ensure!(
                    verified.production_bond_nominal()? == nominal,
                    "bond nominal changed"
                );
            }
            _ => anyhow::bail!("unsupported active spot instrument"),
        }
        let remaining = observation
            .lots_requested
            .checked_sub(observation.lots_executed)
            .context("remaining spot lots overflow")?;
        anyhow::ensure!(
            !observation.status.is_terminal() && remaining > 0,
            "inactive spot reservation"
        );
        self.native_units(remaining)
    }

    /// Remaining limit notional in settlement-currency nanounits for a
    /// verified spot buy. This is a calculation, not broker reservation or
    /// commission authority.
    pub(crate) fn remaining_spot_buy_notional(
        &self,
        observation: &BrokerOrderObservation,
        verified: &VerifiedInstrument,
    ) -> anyhow::Result<i128> {
        let units = self.remaining_spot_units(observation, verified)?;
        anyhow::ensure!(
            self.side == OrderSide::Buy
                && (self.price_unit == PriceUnit::Currency
                    || self.production_bond_nominal.is_some()),
            "remaining notional requires an active spot buy"
        );
        let price = self
            .price_nanos
            .context("market buy reservation has no bounded limit price")?;
        anyhow::ensure!(
            price > 0
                && self
                    .native_price
                    .is_some_and(|p| ratio(p, Decimal::ONE, 9).ok() == Some(price)),
            "invalid retained spot buy limit price"
        );
        self.cash_limit_value(verified, units)
    }

    pub(crate) fn cash_limit_value(
        &self,
        verified: &VerifiedInstrument,
        units: i64,
    ) -> anyhow::Result<i128> {
        self.cash_limit_value_with_reference(Some(verified), units)
    }

    pub(crate) fn cash_limit_value_with_reference(
        &self,
        verified: Option<&VerifiedInstrument>,
        units: i64,
    ) -> anyhow::Result<i128> {
        let mut limit = self.cash_price_nanos()?.context("missing cash limit")?;

        if self.production_bond_nominal.is_some() {
            let accrued = ratio(
                verified
                    .context("missing bond reference for cash value")?
                    .bond_accrued()?,
                Decimal::ONE,
                9,
            )?;
            limit = limit
                .checked_add(accrued)
                .context("bond reservation overflow")?;
        }
        limit
            .checked_mul(i128::from(units))
            .context("cash limit value overflow")
    }

    /// Exact REST protobuf-JSON request, with margin consent deliberately disabled.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed retained requests.
    pub fn request_body(&self) -> anyhow::Result<Value> {
        self.validate()?;
        let mut body = json!({
            "accountId": self.account, "orderId": self.request_id.to_string(),
            "instrumentId": self.uid, "quantity": self.lots.to_string(),
            "direction": match self.side { OrderSide::Buy => "ORDER_DIRECTION_BUY", OrderSide::Sell => "ORDER_DIRECTION_SELL" },
            "orderType": if self.instruction == OrderInstruction::Market { "ORDER_TYPE_MARKET" } else { "ORDER_TYPE_LIMIT" },
            "confirmMarginTrade": false,
        });

        if let Some(nanos) = self.price_nanos {
            body["price"] = wire_price(nanos)?;
            body["priceType"] = json!(self.price_unit.wire());
            body["timeInForce"] = json!(self.instruction.wire_time_in_force());
        }
        Ok(body)
    }

    pub(crate) fn prepare_replacement(
        &self,
        command: &ModifyOrder,
        cached: &OrderAny,
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        let revised =
            self.replacement_candidate(command, cached, verified, terms, at, max_age_ns)?;
        revised.validate_replacement(self)?;
        Ok(revised)
    }

    // Only the sandbox cash client can collect a book after checking funds.
    // Always validate the final request before encoding or journaling it.
    pub(crate) fn replacement_candidate(
        &self,
        command: &ModifyOrder,
        cached: &OrderAny,
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        if matches!(
            verified.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        ) {
            anyhow::ensure!(
                cached.account_id() == Some(Environment::Sandbox.account_id(&self.account)?)
                    && crate::recovery::independent_day_limit(cached)
                    && cached.exec_algorithm_id().is_none()
                    && self.release_submission.is_none(),
                "derivative replacement requires an independent sandbox DAY limit"
            );
        }

        anyhow::ensure!(
            self.matches_listing(verified),
            "replacement listing changed"
        );

        match (verified.manifest.family, self.production_bond_nominal) {
            (InstrumentFamily::Share | InstrumentFamily::Fund, None) => {}
            (InstrumentFamily::Future, None) => {
                self.verify_futures_tick(terms)?;
                anyhow::ensure!(
                    self.price_unit == PriceUnit::Points
                        && self.terms_id == terms.id
                        && terms.money.currency == Currency::RUB(),
                    "futures replacement terms changed"
                );
            }
            (InstrumentFamily::Option, None) => {
                anyhow::ensure!(
                    self.price_unit == PriceUnit::Currency
                        && self.terms_id == terms.id
                        && terms.money.currency == Currency::RUB()
                        && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                        && self.price_nanos
                            == Some(ratio(
                                self.native_price.context("missing option premium")?,
                                Decimal::ONE,
                                9,
                            )?),
                    "option replacement premium terms changed"
                );
            }
            (InstrumentFamily::Currency, None) => {
                let QuoteConvention::CurrencyPerQuoteNominal { quote_nominal } =
                    terms.money.quotation
                else {
                    anyhow::bail!("missing deliverable quote nominal");
                };
                anyhow::ensure!(
                    self.price_unit == PriceUnit::Currency
                        && self.terms_id == terms.id
                        && terms.money.currency == Currency::RUB()
                        && quote_nominal > Decimal::ZERO
                        && self.price_nanos
                            == Some(ratio(
                                self.native_price.context("missing deliverable limit")?,
                                quote_nominal,
                                9,
                            )?),
                    "deliverable replacement terms changed"
                );
            }
            (InstrumentFamily::Bond, None) => {
                let nominal = crate::live_instruments::money(
                    &verified.source["instrument"]["nominal"],
                    Currency::RUB(),
                )?;
                anyhow::ensure!(
                    self.price_unit == PriceUnit::Points
                        && self.terms_id == terms.id
                        && terms.money.currency == Currency::RUB()
                        && matches!(terms.money.quotation, QuoteConvention::CleanPercent {
                            nominal: amount, nominal_currency, nominal_fx: None
                        } if amount == nominal && nominal_currency == Currency::RUB()),
                    "sandbox bond replacement terms changed"
                );
            }
            (InstrumentFamily::Bond, Some(retained)) => {
                anyhow::ensure!(
                    verified.production_bond_nominal()? == retained
                        && matches!(terms.money.quotation, QuoteConvention::CleanPercent {
                            nominal, nominal_currency, nominal_fx: None
                        } if nominal == retained && nominal_currency == Currency::RUB()),
                    "replacement bond nominal or currency changed"
                );
            }
            _ => anyhow::bail!("unsupported replacement instrument"),
        }
        anyhow::ensure!(
            command.client_order_id == self.client_order_id
                && command.instrument_id == self.instrument
                && command.ts_init <= at
                && command.trigger_price.is_none()
                && command.params.is_none()
                && command.strategy_id == cached.strategy_id()
                && command.trader_id == cached.trader_id()
                && command.venue_order_id.is_some()
                && command.venue_order_id == cached.venue_order_id()
                && cached.filled_qty().is_zero()
                && !cached.has_pending_cancel_command()
                && (cached.status() == OrderStatus::Accepted
                    || cached
                        .has_only_pending_command(OrderStatus::PendingUpdate, command.command_id)),
            "unsupported cash replacement target"
        );
        let quantity = command.quantity.unwrap_or(cached.quantity());
        if quantity != cached.quantity() {
            let list_reduction = (matches!(
                verified.manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund
            ) || (self.production_bond_nominal.is_none()
                && cached.account_id() == Some(Environment::Sandbox.account_id(&self.account)?)))
                && crate::recovery::independent_day_limit(cached)
                && cached.order_list_id() == cached.init_event().order_list_id
                && !cached.is_reduce_only()
                && quantity < cached.quantity();
            let bracket_reduction = cached.contingency_type() == Some(ContingencyType::Oto)
                && cached.order_list_id().is_some()
                && cached.order_list_id() == cached.init_event().order_list_id
                && cached.is_buy()
                && !cached.is_reduce_only()
                && matches!(
                    verified.manifest.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund
                )
                && cached.account_id() == Some(Environment::Sandbox.account_id(&self.account)?)
                && quantity < cached.quantity();
            anyhow::ensure!(
                cached.parent_order_id().is_none()
                    && (bracket_reduction
                        || (cached.contingency_type().is_none()
                            && (cached.order_list_id().is_none() || list_reduction)))
                    && cached.exec_algorithm_id().is_none()
                    && (!cached.is_reduce_only() || quantity < cached.quantity()),
                "cannot resize linked orders or enlarge a reduce-only sale"
            );
        }
        let mut revised = Self::prepare(
            &self.account,
            command.command_id,
            self.client_order_id,
            verified,
            terms,
            self.side,
            self.instruction,
            quantity.as_decimal(),
            command
                .price
                .map(|price| price.as_decimal())
                .or(self.native_price),
            at,
            max_age_ns,
        )?;
        revised.production_bond_nominal = self.production_bond_nominal;
        revised.reduction = self.reduction;
        revised.short_strategy = self.short_strategy;
        Ok(revised)
    }

    pub(crate) fn moves_toward_market(&self, original: &Self) -> bool {
        match (self.native_price, original.native_price) {
            (Some(new), Some(old)) => {
                (self.side == OrderSide::Buy && new > old)
                    || (self.side == OrderSide::Sell && new < old)
            }
            _ => false,
        }
    }

    // Compare against the immediately preceding revision, even after a restart.
    // Older journals without a listing family only support price-only moves.
    pub(crate) fn valid_passive_size(&self, original: &Self) -> bool {
        self.lots == original.lots
            || (self.lots < original.lots
                && original.family == self.family
                && matches!(
                    self.family,
                    Some(InstrumentFamily::Share | InstrumentFamily::Fund)
                ))
    }

    pub(crate) fn has_reprice_book(&self) -> bool {
        self.reprice_book.is_some()
    }

    pub(crate) fn has_bound_reprice_book(&self) -> bool {
        self.reprice_book
            .as_ref()
            .is_some_and(|book| book.account_id.is_some())
    }

    pub(crate) fn bind_reprice_release(&mut self, release_id: UUID4) -> anyhow::Result<()> {
        let book = self
            .reprice_book
            .as_mut()
            .context("missing replacement book")?;
        anyhow::ensure!(
            book.account_id.is_some() && book.peers.is_empty() && book.release_id.is_none(),
            "released limit requires an exclusive account-bound book"
        );
        book.release_id = Some(release_id);
        Ok(())
    }

    pub(crate) fn reprice_release_id(&self) -> Option<UUID4> {
        self.reprice_book.as_ref()?.release_id
    }

    pub(crate) fn verify_reprice_account(&self, account: AccountId) -> anyhow::Result<()> {
        let book = self
            .reprice_book
            .as_ref()
            .context("missing replacement book")?;
        let retained = match book.account_id {
            Some(id) => id,
            None => Environment::Sandbox.account_id(&self.account)?,
        };
        anyhow::ensure!(account == retained, "replacement book account mismatch");
        Ok(())
    }

    pub(crate) fn verify_reprice_age(&self, at: UnixNanos, window: u64) -> anyhow::Result<()> {
        let book = self
            .reprice_book
            .as_ref()
            .context("missing replacement book")?;
        anyhow::ensure!(
            book.max_age_ns == window
                && book.checked_at <= at
                && at
                    .as_u64()
                    .checked_sub(book.quote.ts_event.as_u64())
                    .is_some_and(|age| age <= window),
            "replacement book outside authorized window"
        );
        Ok(())
    }

    pub(crate) fn verify_reprice_inventory(&self, pending: &[UUID4]) -> anyhow::Result<()> {
        let book = self
            .reprice_book
            .as_ref()
            .context("missing replacement book")?;
        anyhow::ensure!(
            pending.contains(&book.target)
                && (book.account_id.is_some() || pending.len() == 1)
                && book
                    .peers
                    .iter()
                    .copied()
                    .eq(pending.iter().copied().filter(|id| *id != book.target)),
            "replacement book differs from working inventory"
        );
        Ok(())
    }

    pub(crate) fn retain_reprice_book(
        &mut self,
        target: UUID4,
        pending: &[UUID4],
        account_id: AccountId,
        quote: QuoteTick,
        checked_at: UnixNanos,
        max_age_ns: u64,
    ) {
        self.reprice_book = Some(Box::new(RepriceBook {
            account_id: Some(account_id),
            release_id: None,
            peers: pending.iter().copied().filter(|id| *id != target).collect(),
            target,
            quote,
            checked_at,
            max_age_ns,
        }));
    }

    // Immutable order terms and bracket trigger levels belong to the initial
    // submission. The price direction and book belong to the immediate predecessor.
    pub(crate) fn validate_replacement_scope(&self, original: &Self) -> anyhow::Result<()> {
        self.validate()?;
        anyhow::ensure!(
            self.request_id != original.request_id
                && self.direct_submission.is_none()
                && self.bracket_submission.is_none()
                && self.list_submission.is_none()
                && self.release_submission.is_none()
                && self.account == original.account
                && self.client_order_id == original.client_order_id
                && self.instrument == original.instrument
                && self.uid == original.uid
                && ((original.production_bond_nominal.is_none()
                    && original.floating_bond_contract.is_none())
                    || self.floating_bond_contract == original.floating_bond_contract)
                && original
                    .listing
                    .as_ref()
                    .is_none_or(|prior| self.listing.as_ref() == Some(prior))
                && original
                    .family
                    .is_none_or(|family| self.family == Some(family))
                && self.side == original.side
                && self.short_strategy == original.short_strategy
                && self.reduction == original.reduction
                && self.instruction == OrderInstruction::LimitDay
                && original.instruction == OrderInstruction::LimitDay
                && original.bracket_submission.as_ref().is_none_or(|entry| {
                    self.lots <= original.lots
                        && self.terms_id == original.terms_id
                        && self
                            .native_price
                            .is_some_and(|price| entry.contains_price(price))
                })
                && (self.reduction.is_none() || self.lots <= original.lots)
                && self.production_bond_nominal == original.production_bond_nominal
                && self.futures_tick == original.futures_tick
                && (self.price_unit != PriceUnit::Points || self.terms_id == original.terms_id)
                && self.lot_size == original.lot_size
                && self.price_unit == original.price_unit
                && ((self.price_unit != PriceUnit::Points
                    && original.bracket_submission.is_none())
                    || self.price_nanos
                        == Some(ratio(
                            self.native_price.context("missing replacement limit")?,
                            Decimal::ONE,
                            9
                        )?))
                && self.price_precision == original.price_precision
                && self.size_precision == original.size_precision
                && self.prepared_at >= original.prepared_at,
            "replacement changes the retained order scope"
        );
        Ok(())
    }

    pub(crate) fn validate_replacement(&self, original: &Self) -> anyhow::Result<()> {
        self.validate_replacement_scope(original)?;
        let old = original
            .native_price
            .context("original limit price missing")?;
        let new = self
            .native_price
            .context("replacement limit price missing")?;

        if let Some(book) = &self.reprice_book {
            let quote = &book.quote;
            let bid = quote.bid_price.as_decimal();
            let ask = quote.ask_price.as_decimal();
            anyhow::ensure!(
                book.target == original.request_id
                    && self.moves_toward_market(original)
                    && self.valid_passive_size(original)
                    && (self.lots == original.lots || book.account_id.is_some())
                    && self.terms_id == original.terms_id
                    && self.price_unit == PriceUnit::Currency
                    && self.price_nanos == Some(ratio(new, Decimal::ONE, 9)?)
                    && self.short_strategy.is_none()
                    && self.reduction.is_none()
                    && quote.instrument_id == self.instrument
                    && bid > Decimal::ZERO
                    && ask > bid
                    && !quote.bid_size.is_zero()
                    && !quote.ask_size.is_zero()
                    && ((self.side == OrderSide::Buy && new <= bid)
                        || (self.side == OrderSide::Sell && new >= ask)),
                "invalid passive cash replacement or book"
            );
            anyhow::ensure!(
                book.max_age_ns > 0
                    && quote.ts_event.as_u64() > 0
                    && quote.ts_event <= quote.ts_init
                    && self.prepared_at <= quote.ts_init
                    && quote.ts_init <= book.checked_at
                    && book.checked_at.as_u64() - quote.ts_event.as_u64() <= book.max_age_ns,
                "stale or inconsistent passive replacement book"
            );
            return Ok(());
        }
        anyhow::ensure!(
            (self.lots != original.lots && new == old)
                || (self.side == OrderSide::Buy && new < old)
                || (self.side == OrderSide::Sell && new > old),
            "replacement must resize or move the limit away from the market"
        );
        Ok(())
    }

    pub(crate) fn replace_body(&self, original: &Self, venue: &str) -> anyhow::Result<Value> {
        self.validate_replacement(original)?;
        segment(venue)?;
        let price = wire_price(self.price_nanos.context("replacement price missing")?)?;
        Ok(json!({
            "accountId": self.account,
            "orderId": venue,
            "orderIdType": "ORDER_ID_TYPE_EXCHANGE",
            "idempotencyKey": self.request_id.to_string(),
            "quantity": self.lots.to_string(),
            "price": price,
            "priceType": self.price_unit.wire(),
            "confirmMarginTrade": false,
        }))
    }

    pub(crate) fn is_derivative_release(&self) -> bool {
        let Some(event) = self.release_submission() else {
            return false;
        };

        match self.reduction {
            Some((strategy, target)) => {
                self.is_derivative_ioc()
                    && !strategy.is_external()
                    && strategy == event.strategy_id
                    && target
                        == nautilus_common::cache::netting_position_id(self.instrument(), strategy)
            }
            None => {
                matches!(
                    self.family,
                    Some(InstrumentFamily::Future | InstrumentFamily::Option)
                ) && matches!(
                    self.instruction,
                    OrderInstruction::LimitIoc | OrderInstruction::LimitDay
                ) && self.side == OrderSide::Buy
                    && self.short_strategy.is_none()
            }
        }
    }

    pub(crate) fn is_derivative_ioc(&self) -> bool {
        self.instruction == OrderInstruction::LimitIoc
            && matches!(
                self.family,
                Some(InstrumentFamily::Future | InstrumentFamily::Option)
            )
    }

    pub(crate) fn verify_ioc_execution(
        &self,
        obs: &BrokerOrderObservation,
        total: i128,
    ) -> anyhow::Result<()> {
        let limit = self.native_price.context("missing derivative limit")?;
        let unit = if let Some(tick) = &self.futures_tick {
            tick.notional(limit)?.amount_nanos
        } else {
            anyhow::ensure!(
                total > 0 && self.price_unit == PriceUnit::Currency,
                "invalid option IOC amount"
            );
            ratio(limit, Decimal::ONE, 9)?
        };
        let bound = unit
            .checked_mul(i128::from(self.native_units(obs.lots_executed)?))
            .context("derivative IOC limit overflow")?;
        anyhow::ensure!(
            match self.side {
                OrderSide::Buy => total <= bound,
                OrderSide::Sell => total >= bound,
            },
            "derivative IOC total outside submitted limit"
        );
        let mut gross = 0_i128;

        for stage in &obs.stages {
            let price = stage.price.amount_nanos;
            anyhow::ensure!(
                stage.price.currency == Currency::RUB()
                    && (self.has_futures_tick() || price > 0)
                    && match self.side {
                        OrderSide::Buy => price <= unit,
                        OrderSide::Sell => price >= unit,
                    },
                "derivative IOC stage outside submitted limit"
            );
            gross = price
                .checked_mul(i128::from(self.native_units(stage.lots)?))
                .and_then(|amount| gross.checked_add(amount))
                .context("derivative IOC stage overflow")?;
        }
        anyhow::ensure!(
            !obs.stages_complete() || total == gross,
            "derivative IOC stages disagree with total"
        );
        Ok(())
    }

    // GetSandboxOrderState may echo the execution price in the limit field.
    // The durable limit remains authoritative. Never use an echo to create fills.
    pub(crate) fn sandbox_derivative_ioc_total(
        &self,
        raw: &Value,
        terms: &DatedTerms,
        status: BrokerOrderStatus,
    ) -> anyhow::Result<Option<i128>> {
        use nautilus_model::financial::QuantityUnit;

        let future = self.has_futures_tick();
        let expected = if future {
            InstrumentFamily::Future
        } else {
            InstrumentFamily::Option
        };
        anyhow::ensure!(
            self.instruction == OrderInstruction::LimitIoc
                && self.instrument == terms.instrument
                && self.terms_id == terms.id
                && terms.money.currency == Currency::RUB()
                && terms.money.lot_size == Decimal::from(self.lot_size)
                && self.family.is_none_or(|family| family == expected),
            "invalid sandbox derivative IOC scope"
        );

        if future {
            self.verify_futures_tick(terms)?;
        } else {
            anyhow::ensure!(
                matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit),
                "invalid option quotation"
            );
        }
        let wire: WireMoney = serde_json::from_value(raw["initialSecurityPrice"].clone())?;
        let price = wire.value.decimal()?;
        let limit = self.native_price.context("missing derivative limit")?;
        let executed = integer(&raw["lotsExecuted"])?;
        let filled = status.is_terminal() && executed > 0;
        anyhow::ensure!(
            wire.currency
                .eq_ignore_ascii_case(if future { "pt." } else { "rub" })
                && (future || price > Decimal::ZERO)
                && (price == limit
                    || filled
                        && match self.side {
                            OrderSide::Buy => price < limit,
                            OrderSide::Sell => price > limit,
                        }),
            "sandbox derivative IOC price differs from durable intent"
        );

        if !filled {
            return Ok(None);
        }
        let total: WireMoney = serde_json::from_value(raw["executedOrderPrice"].clone())?;
        let total = total.exact()?;
        let amount = terms.money.consideration(
            price,
            Decimal::from(self.native_units(executed)?),
            QuantityUnit::Native,
        )?;
        anyhow::ensure!(
            total.currency == Currency::RUB()
                && (if price == limit {
                    match self.side {
                        OrderSide::Buy => total.amount_nanos <= amount.amount_nanos,
                        OrderSide::Sell => total.amount_nanos >= amount.amount_nanos,
                    }
                } else {
                    total == amount
                })
                && (future || total.amount_nanos > 0),
            "sandbox derivative IOC execution total mismatch"
        );
        Ok(Some(total.amount_nanos))
    }

    pub(crate) fn verify_class_limit(&self, raw: &Value, terms: &DatedTerms) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.instrument == terms.instrument
                && self.terms_id == terms.id
                && terms.money.lot_size == Decimal::from(self.lot_size),
            "working class limit terms differ from durable intent"
        );

        if self.has_futures_tick() {
            self.verify_futures_tick(terms)?;
        }
        let wire: WireMoney = serde_json::from_value(
            raw.get("initialSecurityPrice")
                .context("missing working limit price")?
                .clone(),
        )?;
        let amount = wire.value.decimal()?;
        let expected = self.native_price.context("missing retained class limit")?;
        // A filled sandbox FOK can report the execution price in initialSecurityPrice.
        // Settlement still checks each independent operation trade against the limit.
        let filled_fok = self.instruction == OrderInstruction::LimitFok
            && raw["executionReportStatus"] == "EXECUTION_REPORT_STATUS_FILL";
        let accepts = |reported: Decimal, limit: Decimal| {
            if filled_fok {
                reported > Decimal::ZERO
                    && match self.side {
                        OrderSide::Buy => reported <= limit,
                        OrderSide::Sell => reported >= limit,
                    }
            } else {
                reported == limit
            }
        };
        let matched = match (self.price_unit, terms.money.quotation) {
            (
                PriceUnit::Points,
                QuoteConvention::Points { .. } | QuoteConvention::CleanPercent { .. },
            ) if wire.currency.eq_ignore_ascii_case("pt.") => accepts(amount, expected),
            (
                PriceUnit::Points,
                QuoteConvention::CleanPercent {
                    nominal,
                    nominal_currency,
                    nominal_fx: None,
                },
            ) if wire.currency.eq_ignore_ascii_case("rub")
                && nominal_currency == Currency::RUB() =>
            {
                expected
                    .checked_mul(nominal)
                    .zip(amount.checked_mul(Decimal::from(100)))
                    .is_some_and(|(limit, reported)| accepts(reported, limit))
            }
            (PriceUnit::Currency, QuoteConvention::CurrencyPerUnit)
                if wire.currency.eq_ignore_ascii_case("rub")
                    && terms.money.currency == Currency::RUB() =>
            {
                expected == amount && self.price_nanos == Some(ratio(amount, Decimal::ONE, 9)?)
            }
            (PriceUnit::Currency, QuoteConvention::CurrencyPerQuoteNominal { quote_nominal })
                if wire.currency.eq_ignore_ascii_case("rub")
                    && terms.money.currency == Currency::RUB() =>
            {
                self.price_nanos == Some(ratio(expected, quote_nominal, 9)?)
                    && amount
                        .checked_mul(quote_nominal)
                        .is_some_and(|native| accepts(native, expected))
            }
            _ => false,
        };
        anyhow::ensure!(matched, "working class limit differs from durable intent");
        Ok(())
    }

    fn reported_cash_price(raw: &Value) -> anyhow::Result<i128> {
        let price: WireMoney = serde_json::from_value(
            raw.get("initialSecurityPrice")
                .context("broker cash price missing")?
                .clone(),
        )?;
        let price = price.exact()?;
        anyhow::ensure!(
            price.currency == Currency::RUB(),
            "broker cash price must be RUB"
        );
        Ok(price.amount_nanos)
    }

    // A working bond limit can be in points or clean RUB per security.
    // Bind either representation to the nominal retained at submission.
    fn verify_active_bond_limit(&self, raw: &Value) -> anyhow::Result<()> {
        let price: WireMoney = serde_json::from_value(raw["initialSecurityPrice"].clone())?;
        let (unit, expected) = if price.currency.eq_ignore_ascii_case("pt.") {
            (PriceUnit::Points, self.price_nanos)
        } else {
            anyhow::ensure!(
                price.currency.eq_ignore_ascii_case("rub"),
                "unexpected bond limit currency"
            );
            (PriceUnit::Currency, self.cash_price_nanos()?)
        };
        anyhow::ensure!(
            self.production_bond_nominal.is_some()
                && self.instruction == OrderInstruction::LimitDay
                && raw.get("priceType").is_none_or(|kind| kind == unit.wire())
                && Some(price.value.decimal()?.mantissa()) == expected,
            "active bond limit differs from durable intent"
        );
        Ok(())
    }

    pub(crate) fn verify_cash_limit_price(&self, raw: &Value) -> anyhow::Result<()> {
        anyhow::ensure!(
            Some(Self::reported_cash_price(raw)?) == self.cash_price_nanos()?,
            "broker cash limit price differs from durable intent"
        );
        Ok(())
    }

    pub(crate) fn query_body(&self) -> Value {
        let unit = if self.production_bond_nominal.is_some() {
            PriceUnit::Currency
        } else {
            self.price_unit
        };
        json!({"accountId": self.account, "orderId": self.request_id.to_string(),
            "orderIdType": "ORDER_ID_TYPE_REQUEST", "priceType": unit.wire()})
    }

    pub(crate) fn cancel_body(&self) -> Value {
        json!({"accountId": self.account, "orderId": self.request_id.to_string(),
            "orderIdType": "ORDER_ID_TYPE_REQUEST"})
    }
}

/// Broker-observed status, not a synthetic fill or cancellation event.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub enum BrokerOrderStatus {
    #[serde(rename = "EXECUTION_REPORT_STATUS_NEW")]
    New,
    #[serde(rename = "EXECUTION_REPORT_STATUS_PARTIALLYFILL")]
    Partial,
    #[serde(rename = "EXECUTION_REPORT_STATUS_FILL")]
    Filled,
    #[serde(rename = "EXECUTION_REPORT_STATUS_CANCELLED")]
    Cancelled,
    #[serde(rename = "EXECUTION_REPORT_STATUS_REJECTED")]
    Rejected,
}

impl BrokerOrderStatus {
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Filled | Self::Cancelled | Self::Rejected)
    }
}

// The sandbox order service clock can lag the local clock used for durable intent receipts
pub(crate) const MAX_BROKER_CLOCK_LAG_NS: u64 = 10_000_000_000;

pub(crate) fn broker_timestamp_since_intent(timestamp: UnixNanos, earliest: UnixNanos) -> bool {
    timestamp.as_u64() > 0
        && timestamp.as_u64().saturating_add(MAX_BROKER_CLOCK_LAG_NS) >= earliest.as_u64()
}

pub(crate) fn broker_timestamp_in_window(
    timestamp: UnixNanos,
    earliest: UnixNanos,
    received: UnixNanos,
) -> bool {
    timestamp <= received && broker_timestamp_since_intent(timestamp, earliest)
}

pub(crate) fn operation_trade_time_matches(
    operation: UnixNanos,
    stage: UnixNanos,
    production: bool,
) -> bool {
    const NANOS_PER_MILLISECOND: u64 = 1_000_000;
    // Production operations can truncate the timestamp returned by OrderState
    operation == stage
        || production
            && operation.as_u64().is_multiple_of(NANOS_PER_MILLISECOND)
            && operation.as_u64()
                == stage.as_u64().div_euclid(NANOS_PER_MILLISECOND) * NANOS_PER_MILLISECOND
}

/// Actual stage from broker state. Futures store the exact per-contract notional
/// converted from points using the tick retained with the order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerFillStage {
    pub trade_id: String,
    pub lots: i64,
    pub price: ExactMoney,
    pub execution_at: UnixNanos,
}

/// Cumulative observation. A missing actual fee remains None, never estimated fee.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrokerOrderObservation {
    pub request_id: UUID4,
    pub venue_order_id: String,
    pub status: BrokerOrderStatus,
    pub lots_requested: i64,
    pub lots_executed: i64,
    pub actual_commission: Option<ExactMoney>,
    pub stages: Vec<BrokerFillStage>,
    pub observed_at: UnixNanos,
    pub order_date: Option<UnixNanos>,
}

#[derive(Deserialize)]
struct WireMoney {
    currency: String,
    #[serde(flatten)]
    value: Quotation,
}
impl WireMoney {
    fn exact(&self) -> anyhow::Result<ExactMoney> {
        Ok(ExactMoney {
            currency: self.currency.to_ascii_uppercase().parse::<Currency>()?,
            amount_nanos: ratio(self.value.decimal()?, Decimal::ONE, 9)?,
        })
    }
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireStage {
    trade_id: String,
    quantity: Value,
    price: WireMoney,
    execution_time: Timestamp,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct WireObservation {
    order_id: String,
    order_request_id: String,
    instrument_uid: String,
    execution_report_status: BrokerOrderStatus,
    lots_requested: Value,
    lots_executed: Value,
    direction: String,
    order_type: String,
    executed_commission: Option<WireMoney>,
    order_date: Option<Timestamp>,
    #[serde(default)]
    stages: Vec<WireStage>,
}

// A terminal state can be the first response after a lost submission.
// Verify zero settlement before releasing the order from recovery.
pub(crate) fn verify_empty_derivative_cancellation(row: &Value) -> anyhow::Result<()> {
    anyhow::ensure!(
        row["executionReportStatus"] == "EXECUTION_REPORT_STATUS_CANCELLED"
            && integer(&row["lotsExecuted"])? == 0,
        "missing DAY order has no confirmed unfilled cancellation"
    );
    verify_unfilled_derivative_fields(row)
}

// NEW acknowledgements and lists can omit settlement fields. A terminal
// cancellation must explicitly prove zero settlement. initialCommission
// and totalOrderAmount may still include the original estimate.
pub(crate) fn verify_unfilled_derivative_fields(row: &Value) -> anyhow::Result<()> {
    let working = row["executionReportStatus"] == "EXECUTION_REPORT_STATUS_NEW";
    anyhow::ensure!(
        (working && row.get("stages").is_none())
            || row["stages"].as_array().is_some_and(Vec::is_empty),
        "unfilled derivative DAY order has inconsistent stages"
    );

    for field in [
        "executedOrderPrice",
        "executedCommission",
        "serviceCommission",
    ] {
        if working && row.get(field).is_none() {
            continue;
        }
        anyhow::ensure!(
            crate::live_instruments::money(&row[field], Currency::RUB())?.is_zero(),
            "unfilled derivative DAY order has a nonzero {field}"
        );
    }
    Ok(())
}

impl BrokerOrderObservation {
    /// Validate a PostOrder/GetOrderState response against the immutable request.
    ///
    /// # Errors
    /// Returns an error if it encounters identity, side/type, price, quantity, status or stage
    /// inconsistencies.
    pub fn decode(
        order: &PreparedOrder,
        value: Value,
        observed_at: UnixNanos,
    ) -> anyhow::Result<Self> {
        // PostOrder and GetOrderState must agree with the unfilled limit.
        // After execution the sandbox may report an improved fill price.
        if order.is_new_cash_day_limit(&value) {
            order.verify_cash_limit_price(&value)?;
        }

        if order.production_bond_nominal.is_some() {
            anyhow::ensure!(
                value
                    .get("accountId")
                    .is_none_or(|id| id == order.account())
                    && value.get("positionUid").is_none_or(|uid| order
                        .listing
                        .as_ref()
                        .is_some_and(|listing| uid == listing.position_uid())),
                "bond observation differs from retained account or position"
            );
            // Sparse individual states may omit the price. Never ignore a
            // contradictory quote, even before the next active inventory.
            if value.get("initialSecurityPrice").is_some()
                && matches!(
                    value["executionReportStatus"].as_str(),
                    Some("EXECUTION_REPORT_STATUS_NEW" | "EXECUTION_REPORT_STATUS_PARTIALLYFILL")
                )
            {
                order.verify_active_bond_limit(&value)?;
            }
        }
        Self::decode_fields(order, value, observed_at)
    }

    pub(crate) fn decode_unfilled_contract(
        order: &PreparedOrder,
        row: &Value,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        let unit = match order.family() {
            Some(InstrumentFamily::Future) => "pt.",
            Some(InstrumentFamily::Option) => "rub",
            _ => anyhow::bail!("expected a futures or option order"),
        };
        let limit: WireMoney = serde_json::from_value(row["initialSecurityPrice"].clone())?;
        anyhow::ensure!(
            limit.currency.eq_ignore_ascii_case(unit)
                && Some(limit.value.decimal()?) == order.native_price
                && row.get("accountId").is_none_or(|id| id == order.account())
                && row
                    .get("priceType")
                    .is_none_or(|kind| kind == order.price_unit.wire()),
            "contract account, quote unit or limit differs from durable intent"
        );
        let obs = Self::decode(order, row.clone(), at)?;
        anyhow::ensure!(
            obs.order_date.is_some_and(|date| date <= at)
                && obs.lots_executed == 0
                && (obs.status.is_terminal() || order.instruction == OrderInstruction::LimitDay),
            "expected dated unfilled DAY or terminal unfilled IOC contract state"
        );
        verify_unfilled_derivative_fields(row)?;
        Ok(obs)
    }

    pub(crate) fn decode_listed_derivative(
        order: &PreparedOrder,
        mut row: Value,
        terms: &DatedTerms,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        if let Some(tick) = &order.futures_tick {
            order.verify_futures_tick(terms)?;
            tick.normalize_list_price(
                row.get_mut("initialSecurityPrice")
                    .context("missing listed limit price")?,
            )?;

            if let Some(stages) = row.get_mut("stages").and_then(Value::as_array_mut) {
                for stage in stages {
                    tick.normalize_list_price(
                        stage
                            .get_mut("price")
                            .context("missing listed stage price")?,
                    )?;
                }
            }
        }
        order.verify_class_limit(&row, terms)?;
        Self::decode(order, row, at)
    }

    pub(crate) fn confirm_unpriced_acknowledgement(
        order: &PreparedOrder,
        acknowledgement: Value,
        acknowledged_at: UnixNanos,
        state: Value,
        received_at: UnixNanos,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            order.is_new_cash_day_limit(&acknowledgement)
                && acknowledgement.get("initialSecurityPrice").is_none(),
            "expected an unpriced cash DAY acknowledgement"
        );
        let prior = Self::decode_fields(order, acknowledgement, acknowledged_at)?;
        let confirmed = Self::decode(order, state, received_at)?;
        confirmed.follows(&prior)?;
        Ok(confirmed)
    }

    fn decode_fields(
        order: &PreparedOrder,
        value: Value,
        observed_at: UnixNanos,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            order.instruction.matches_reported_time_in_force(&value),
            "broker time in force differs from retained instruction"
        );

        if order.instruction == OrderInstruction::LimitDay
            && matches!(
                order.family(),
                Some(InstrumentFamily::Future | InstrumentFamily::Option)
            )
            && value["executionReportStatus"] == "EXECUTION_REPORT_STATUS_NEW"
        {
            verify_unfilled_derivative_fields(&value)?;
        }
        let wire: WireObservation = serde_json::from_value(value)?;
        anyhow::ensure!(
            wire.order_request_id == order.request_id.to_string()
                && wire.instrument_uid == order.uid,
            "broker observation identity mismatch"
        );
        anyhow::ensure!(
            !wire.order_id.is_empty()
                && wire.order_id.len() <= 128
                && wire.order_id.trim() == wire.order_id,
            "missing or malformed venue order id"
        );
        anyhow::ensure!(
            wire.direction
                == match order.side {
                    OrderSide::Buy => "ORDER_DIRECTION_BUY",
                    OrderSide::Sell => "ORDER_DIRECTION_SELL",
                }
                && wire.order_type
                    == if order.instruction == OrderInstruction::Market {
                        "ORDER_TYPE_MARKET"
                    } else {
                        "ORDER_TYPE_LIMIT"
                    },
            "broker direction or order type mismatch"
        );
        let requested = integer(&wire.lots_requested)?;
        let executed = integer(&wire.lots_executed)?;
        anyhow::ensure!(
            requested == order.lots && (0..=requested).contains(&executed),
            "broker lot totals mismatch"
        );
        anyhow::ensure!(
            match wire.execution_report_status {
                BrokerOrderStatus::New | BrokerOrderStatus::Rejected => executed == 0,
                BrokerOrderStatus::Partial =>
                    (!order.is_production_delivery()
                        || order.instruction == OrderInstruction::LimitIoc)
                        && executed > 0
                        && executed < requested,
                BrokerOrderStatus::Filled => executed == requested,
                BrokerOrderStatus::Cancelled =>
                    executed < requested
                        && (order.instruction != OrderInstruction::LimitFok || executed == 0),
            },
            "broker status inconsistent with quantity"
        );
        anyhow::ensure!(
            observed_at >= order.prepared_at,
            "observation predates preparation"
        );
        let order_date = wire
            .order_date
            .map(try_datetime_to_unix_nanos)
            .transpose()?;
        anyhow::ensure!(
            order_date.is_none_or(|at| broker_timestamp_in_window(
                at,
                order.prepared_at,
                observed_at
            )),
            "invalid broker order date"
        );
        let mut seen = HashSet::new();
        let mut stages = Vec::new();
        let mut stage_lots = 0_i64;

        for stage in wire.stages {
            anyhow::ensure!(
                !stage.trade_id.is_empty() && seen.insert(stage.trade_id.clone()),
                "duplicate or missing trade id"
            );
            let lots = integer(&stage.quantity)?;
            anyhow::ensure!(lots > 0, "nonpositive stage quantity");
            stage_lots = stage_lots
                .checked_add(lots)
                .context("stage quantity overflow")?;
            let execution_at = try_datetime_to_unix_nanos(stage.execution_time)?;
            anyhow::ensure!(
                broker_timestamp_in_window(execution_at, order.prepared_at, observed_at),
                "invalid execution timestamp"
            );
            let price = if let Some(tick) = &order.futures_tick {
                anyhow::ensure!(
                    stage.price.currency.eq_ignore_ascii_case("pt."),
                    "futures stage requires an explicit point price"
                );
                tick.notional(stage.price.value.decimal()?)?
            } else if let Some(nominal) = order.production_bond_nominal
                && stage.price.currency.eq_ignore_ascii_case("pt.")
            {
                let clean = stage
                    .price
                    .value
                    .decimal()?
                    .checked_mul(nominal)
                    .and_then(|amount| amount.checked_div(Decimal::from(100)))
                    .context("bond point execution conversion failed")?;
                ExactMoney {
                    currency: Currency::RUB(),
                    amount_nanos: ratio(clean, Decimal::ONE, 9)?,
                }
            } else {
                stage.price.exact()?
            };
            stages.push(BrokerFillStage {
                trade_id: stage.trade_id,
                lots,
                price,
                execution_at,
            });
        }
        anyhow::ensure!(
            stage_lots <= executed,
            "stage quantity exceeds observed executions"
        );
        Ok(Self {
            request_id: order.request_id,
            venue_order_id: wire.order_id,
            status: wire.execution_report_status,
            lots_requested: requested,
            lots_executed: executed,
            actual_commission: wire
                .executed_commission
                .as_ref()
                .map(WireMoney::exact)
                .transpose()?,
            stages,
            observed_at,
            order_date,
        })
    }

    pub(crate) fn validate_retained(&self, order: &PreparedOrder) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.request_id == order.request_id
                && self.lots_requested == order.lots
                && !self.venue_order_id.is_empty()
                && self.venue_order_id.len() <= 128
                && self.observed_at >= order.prepared_at
                && (0..=self.lots_requested).contains(&self.lots_executed),
            "invalid retained observation"
        );
        anyhow::ensure!(
            match self.status {
                BrokerOrderStatus::New | BrokerOrderStatus::Rejected => self.lots_executed == 0,
                BrokerOrderStatus::Partial =>
                    (!order.is_production_delivery()
                        || order.instruction == OrderInstruction::LimitIoc)
                        && self.lots_executed > 0
                        && self.lots_executed < self.lots_requested,
                BrokerOrderStatus::Filled => self.lots_executed == self.lots_requested,
                BrokerOrderStatus::Cancelled =>
                    self.lots_executed < self.lots_requested
                        && (order.instruction != OrderInstruction::LimitFok
                            || self.lots_executed == 0),
            },
            "invalid retained status"
        );
        anyhow::ensure!(
            self.order_date.is_none_or(|at| broker_timestamp_in_window(
                at,
                order.prepared_at,
                self.observed_at
            )),
            "invalid retained order date"
        );
        let mut ids = HashSet::new();
        let mut total = 0_i64;

        for stage in &self.stages {
            anyhow::ensure!(
                !stage.trade_id.is_empty()
                    && ids.insert(&stage.trade_id)
                    && stage.lots > 0
                    && broker_timestamp_in_window(
                        stage.execution_at,
                        order.prepared_at,
                        self.observed_at
                    ),
                "invalid retained execution stage"
            );
            total = total
                .checked_add(stage.lots)
                .context("stage lot overflow")?;
        }
        anyhow::ensure!(total <= self.lots_executed, "invalid retained stage total");
        Ok(())
    }

    /// True only if the response contains all executed lots as distinct actual stages.
    #[must_use]
    pub fn stages_complete(&self) -> bool {
        self.stages
            .iter()
            .try_fold(0_i64, |a, s| a.checked_add(s.lots))
            == Some(self.lots_executed)
    }

    /// Validate a later cumulative observation without re-emitting fills.
    ///
    /// # Errors
    /// Returns an error if it encounters regressions, alias drift, changed retained stage or
    /// terminal status.
    pub fn follows(&self, prior: &Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.request_id == prior.request_id
                && self.venue_order_id == prior.venue_order_id
                && self.lots_requested == prior.lots_requested
                && self.lots_executed >= prior.lots_executed
                && self.observed_at >= prior.observed_at,
            "cumulative observation regressed"
        );
        anyhow::ensure!(
            !prior.status.is_terminal()
                || (self.status == prior.status && self.lots_executed == prior.lots_executed),
            "terminal broker status changed"
        );
        anyhow::ensure!(
            prior.order_date.is_none()
                || self.order_date.is_none()
                || self.order_date == prior.order_date,
            ClientConnectionIssue::BrokerOrderDateChanged
        );

        for old in &prior.stages {
            if let Some(new) = self.stages.iter().find(|s| s.trade_id == old.trade_id) {
                anyhow::ensure!(new == old, "retained trade stage changed");
            }
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #[rstest::rstest]
    fn production_operation_time_can_truncate_an_order_stage_to_milliseconds() {
        let coarse = 1_000_000_u64.into();
        let fine = 1_999_999_u64.into();
        assert!(super::operation_trade_time_matches(coarse, fine, true));
        assert!(!super::operation_trade_time_matches(coarse, fine, false));
        assert!(!super::operation_trade_time_matches(fine, coarse, true));
        assert!(!super::operation_trade_time_matches(
            coarse,
            2_000_000_u64.into(),
            true
        ));
    }

    #[rstest::rstest]
    fn broker_clock_window_has_a_bounded_lag_and_never_admits_future_events() {
        let local = nautilus_core::UnixNanos::from(20_000_000_000_u64);
        assert!(super::broker_timestamp_in_window(
            16_000_000_000_u64.into(),
            local,
            local
        ));
        assert!(!super::broker_timestamp_in_window(
            9_000_000_000_u64.into(),
            local,
            local
        ));
        assert!(!super::broker_timestamp_in_window(
            20_000_000_001_u64.into(),
            local,
            local
        ));
    }

    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::{
        cache::Cache,
        clock::{Clock, VirtualClock},
        messages::execution::TradingCommand,
        msgbus::{self, MessagingSwitchboard, stubs::get_typed_into_message_saving_handler},
    };
    use nautilus_execution::order_emulator::{
        config::OrderEmulatorConfig, emulator::OrderEmulator,
    };
    use nautilus_model::{
        accounts::AccountAny,
        enums::{AccountType, TriggerType},
        events::AccountState,
        financial::{MarginRates, MoneyTerms},
        identifiers::{AccountId, ClientId},
        orders::OrderTestBuilder,
        reports::OrderStatusReport,
        types::{AccountBalance, Money, Price, Quantity},
    };
    use nautilus_portfolio::portfolio::Portfolio;
    use nautilus_risk::engine::{RiskEngine, config::RiskEngineConfig};

    use super::*;
    use crate::{
        automatic_recovery::CashCut, market::MarketMapping, order_journal::OrderJournal,
        provider::InstrumentManifest,
    };

    #[rstest::rstest]
    #[case(10, 5, Some(5))]
    #[case(13, 5, Some(2))]
    #[case(15, 5, Some(0))]
    #[case(16, 5, None)]
    #[case(9, 5, None)]
    #[case(10, 0, None)]
    #[case(u64::MAX, 5, None)]
    fn cash_and_class_command_budget(
        #[case] now: u64,
        #[case] age: u64,
        #[case] expected: Option<u64>,
    ) {
        assert_eq!(
            command_time_left(10.into(), now.into(), age).ok(),
            expected.map(Duration::from_nanos)
        );
    }

    #[rstest::rstest]
    #[case("2026-12-18T20:59:59.999999999Z", true)]
    #[case("2026-12-18T21:00:00Z", false)]
    #[case("2026-12-20T20:59:59Z", false)]
    #[case("2026-12-20T21:00:00Z", true)]
    fn fok_respects_moscow_weekend(#[case] time: &str, #[case] allowed: bool) {
        let at = try_datetime_to_unix_nanos(time.parse().unwrap()).unwrap();
        assert_eq!(
            OrderInstruction::LimitFok.check_submission_day(at).is_ok(),
            allowed
        );
        OrderInstruction::LimitIoc.check_submission_day(at).unwrap();
        OrderInstruction::LimitDay.check_submission_day(at).unwrap();
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn fok_excludes_derivatives(#[case] family: InstrumentFamily) {
        let (mut verified, mut terms) = fixture();
        verified.manifest.family = family;
        if family == InstrumentFamily::Future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
        }
        let error = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("derivative"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitFok,
            Decimal::from(10),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("FOK not admitted for derivatives")
        );
    }

    pub(crate) fn fixture() -> (VerifiedInstrument, DatedTerms) {
        let instrument = "TEST.MOEX".parse().unwrap();
        let verified = VerifiedInstrument {
            manifest: InstrumentManifest {
                mapping: MarketMapping {
                    instrument,
                    uid: "uid".into(),
                    price_precision: 2,
                    size_precision: 0,
                    lot_size: 10,
                },
                family: InstrumentFamily::Share,
                position_uid: "pos".into(),
                ticker: "TEST".into(),
                class_code: "TQBR".into(),
                exchange: "MOEX".into(),
                isin: None,
                expected_expiry: None,
                expected_activation: None,
                expected_underlying_units: None,
            },
            terms_id: "terms".into(),
            min_price_increment: Decimal::new(1, 2),
            observed_at: 10_u64.into(),
            api_trade_available: true,
            buy_available: true,
            sell_available: true,
            source: json!({}),
        };
        let terms = DatedTerms {
            id: "terms".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 2_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: "RUB".parse().unwrap(),
                lot_size: Decimal::from(10),
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        };
        (verified, terms)
    }
    fn cash_bracket(
        id: InstrumentId,
        clock: Rc<RefCell<dyn Clock>>,
        limit: Option<Price>,
    ) -> Vec<OrderAny> {
        sized_cash_bracket(id, clock, limit, Quantity::from(20))
    }

    fn sized_cash_bracket(
        id: InstrumentId,
        clock: Rc<RefCell<dyn Clock>>,
        limit: Option<Price>,
        quantity: Quantity,
    ) -> Vec<OrderAny> {
        use nautilus_common::factories::OrderFactory;
        use nautilus_model::identifiers::TraderId;

        let mut factory = OrderFactory::new(
            TraderId::from("TRADER-001"),
            StrategyId::from("BRACKET-001"),
            None,
            None,
            clock,
            false,
            true,
        );
        factory
            .bracket()
            .instrument_id(id)
            .order_side(OrderSide::Buy)
            .emulate_entry(false)
            .entry_order_type(if limit.is_some() {
                OrderType::Limit
            } else {
                OrderType::Market
            })
            .maybe_entry_price(limit)
            .quantity(quantity)
            .time_in_force(TimeInForce::Day)
            .sl_time_in_force(TimeInForce::Day)
            .tp_time_in_force(TimeInForce::Day)
            .emulation_trigger(TriggerType::BidAsk)
            .contingency_type(ContingencyType::Oco)
            .tp_order_type(OrderType::MarketIfTouched)
            .tp_post_only(false)
            .tp_trigger_price(Price::from("102.00"))
            .sl_trigger_price(Price::from("98.00"))
            .call()
    }

    fn observed_instrument_clock(verified: &VerifiedInstrument) -> Rc<RefCell<dyn Clock>> {
        // The trigger quotes arrive with the verified instrument definition.
        let clock = VirtualClock::new();
        clock.set_time(verified.observed_at);
        Rc::new(RefCell::new(clock))
    }

    fn moex_cache(verified: &VerifiedInstrument, client: ClientId) -> Rc<RefCell<Cache>> {
        cash_cache(verified, client, AccountId::from("TBANK_SANDBOX-account"))
    }

    fn cash_cache(
        verified: &VerifiedInstrument,
        client: ClientId,
        account: AccountId,
    ) -> Rc<RefCell<Cache>> {
        let rub = Currency::RUB();
        let cash = Money::from_decimal_exact(Decimal::from(5000), rub).unwrap();
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new_checked(cash, Money::zero(rub), cash).unwrap()],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(rub),
        );
        let mut cache = Cache::default();
        cache
            .add_instrument(crate::live_instruments::spot_instrument(verified, rub, None).unwrap())
            .unwrap();
        cache.add_account(AccountAny::from(state)).unwrap();
        cache.add_client_account(client, account);
        Rc::new(RefCell::new(cache))
    }

    #[rstest::rstest]
    #[case(OrderType::LimitIfTouched, true, false, false, TimeInForce::Day)]
    #[case(OrderType::MarketIfTouched, true, false, false, TimeInForce::Day)]
    #[case(OrderType::StopLimit, false, false, false, TimeInForce::Day)]
    #[case(OrderType::StopLimit, true, false, false, TimeInForce::Day)]
    #[case(OrderType::StopMarket, true, false, false, TimeInForce::Day)]
    #[case(OrderType::StopLimit, true, true, false, TimeInForce::Day)]
    #[case(OrderType::StopLimit, true, false, true, TimeInForce::Day)]
    #[case(OrderType::StopLimit, true, false, false, TimeInForce::Ioc)]
    #[case(OrderType::StopLimit, true, false, false, TimeInForce::Fok)]
    #[case(OrderType::LimitIfTouched, true, false, false, TimeInForce::Ioc)]
    #[case(OrderType::LimitIfTouched, true, false, false, TimeInForce::Fok)]
    fn emulated_moex_order_requires_release_and_risk_admission(
        #[case] kind: OrderType,
        #[case] restart: bool,
        #[case] cancel: bool,
        #[case] deny: bool,
        #[case] tif: TimeInForce,
        #[values(false, true)] reconnect: bool,
    ) {
        let (verified, terms) = fixture();
        let id = terms.instrument;
        let client = ClientId::from("TBANK");
        let clock = observed_instrument_clock(&verified);
        let mut cache = moex_cache(&verified, client);
        let mut builder = OrderTestBuilder::new(kind);
        builder
            .instrument_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .time_in_force(tif)
            .trigger_price(Price::from("100.00"))
            .emulation_trigger(TriggerType::BidAsk);

        if matches!(kind, OrderType::StopLimit | OrderType::LimitIfTouched) {
            builder.price(Price::from("100.25"));
        }
        let order = builder.build();
        let key = order.client_order_id();
        let mut command = SubmitOrder::new(
            order.trader_id(),
            Some(client),
            order.strategy_id(),
            id,
            key,
            order.init_event().clone(),
            None,
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
            None,
        );
        cache
            .borrow_mut()
            .add_order(order, None, Some(client), false)
            .unwrap();
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let (handler, events) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
        msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
        let mut emulator = OrderEmulator::new(clock.clone(), cache.clone());
        emulator.handle_submit_order(&command);
        let held = cache.borrow().order_owned(&key).unwrap();
        assert_eq!(held.status(), OrderStatus::Emulated);
        assert!(
            resolve_local_release(
                &mut command,
                &held,
                &cache.borrow(),
                client,
                Environment::Sandbox
            )
            .is_err()
        );
        assert!(
            PreparedOrder::from_command("account", &command, &verified, &terms, 11.into(), 10)
                .is_err()
        );

        if restart {
            emulator.on_dispose();
            cache = moex_cache(&verified, client);
            let restored = OrderAny::from_events(held.events_ref().to_vec()).unwrap();
            cache
                .borrow_mut()
                .add_order(restored, None, Some(client), false)
                .unwrap();
            emulator = OrderEmulator::new(clock.clone(), cache.clone());
            emulator.on_start().unwrap();
        }

        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut config = RiskEngineConfig::default();
        if deny {
            config
                .max_notional_per_order
                .insert(id, Decimal::from(2000));
        }
        let risk = Rc::new(RefCell::new(RiskEngine::new(
            config,
            portfolio,
            clock,
            cache.clone(),
        )));
        RiskEngine::register_msgbus_handlers(&risk);
        let quote = |ask: &str| {
            let tick = QuoteTick::new(
                id,
                Price::from("99.90"),
                Price::from(ask),
                Quantity::from(20),
                Quantity::from(20),
                10.into(),
                10.into(),
            );
            cache.borrow_mut().add_quote(tick).unwrap();
            tick
        };
        let touched = matches!(kind, OrderType::LimitIfTouched | OrderType::MarketIfTouched);
        emulator.on_quote_tick(quote(if touched { "100.10" } else { "99.99" }));
        assert!(execution.get_messages().is_empty());

        if reconnect {
            cache
                .borrow_mut()
                .set_execution_stream_check(client, Some(Box::new(|| false)));
            emulator.on_quote_tick(quote("100.00"));
            assert!(execution.get_messages().is_empty());
            assert!(events.get_messages().is_empty());
            assert_eq!(
                cache.borrow().order(&key).unwrap().status(),
                OrderStatus::Emulated
            );
            assert!(emulator.get_submit_order_commands().contains_key(&key));
            cache
                .borrow_mut()
                .set_execution_stream_check(client, Some(Box::new(|| true)));
            emulator.on_quote_tick(quote(if touched { "100.10" } else { "99.99" }));
            assert!(execution.get_messages().is_empty());
            assert!(events.get_messages().is_empty());
        }

        if cancel {
            emulator.cancel_order(&held);
            assert_eq!(
                cache.borrow().order(&key).unwrap().status(),
                OrderStatus::Canceled
            );
        }
        emulator.on_quote_tick(quote("100.00"));
        emulator.on_quote_tick(quote("100.05"));
        let commands = execution.get_messages();
        if cancel || deny {
            assert!(commands.is_empty());
            if deny {
                assert!(matches!(
                    events.get_messages().as_slice(),
                    [OrderEventAny::Denied(_)]
                ));
            }
            return;
        }

        let [TradingCommand::SubmitOrder(released)] = commands.as_slice() else {
            panic!(
                "expected exactly one risk-admitted release, found {commands:?}, events {:?}",
                events.get_messages()
            );
        };
        let cached = cache.borrow().order_owned(&key).unwrap();
        if tif != TimeInForce::Day {
            let mut history = cached.events_ref().to_vec();
            let OrderEventAny::Initialized(original) = &mut history[0] else {
                panic!("missing original trigger");
            };
            original.time_in_force = TimeInForce::Day;
            assert!(OrderAny::from_events(history.clone()).is_err());
            // The live emulator prepends the held history without a database replay.
            let release = history.pop().unwrap();
            let mut inconsistent = OrderAny::try_from(released.order_init.clone()).unwrap();
            let OrderAny::Limit(limit) = &mut inconsistent else {
                panic!("expected a transformed limit");
            };
            assert_eq!(
                history.pop().unwrap(),
                OrderEventAny::Initialized(released.order_init.clone())
            );
            limit.prepend_events(history);
            inconsistent.apply(release).unwrap();
            assert!(validate_local_release(released, &inconsistent).is_err());
            let mut production = released.clone();
            assert!(
                resolve_local_release(
                    &mut production,
                    &cached,
                    &cache.borrow(),
                    client,
                    Environment::Production,
                )
                .unwrap()
                .is_some()
            );
            assert_eq!(production.order_init.time_in_force, tif);
        }
        let mut wire = released.clone();
        let mut altered = released.clone();
        altered.order_init.quantity = Quantity::from(10);
        assert!(
            resolve_local_release(
                &mut altered,
                &cached,
                &cache.borrow(),
                client,
                Environment::Sandbox
            )
            .is_err()
        );
        assert!(
            resolve_local_release(
                &mut wire,
                &held,
                &cache.borrow(),
                client,
                Environment::Sandbox
            )
            .is_err()
        );
        let release_id = resolve_local_release(
            &mut wire,
            &cached,
            &cache.borrow(),
            client,
            Environment::Sandbox,
        )
        .unwrap();
        let OrderEventAny::Released(release) = cached.last_event() else {
            panic!("missing emulator release");
        };
        assert_eq!(release_id, Some(release.event_id));
        assert_eq!(
            submission_time(&wire, &cached, release_id).unwrap(),
            release.ts_init
        );
        assert!(submission_time(&wire, &cached, Some(UUID4::new())).is_err());
        assert_eq!(submission_time(&wire, &held, None).unwrap(), wire.ts_init);
        let mut prepared =
            PreparedOrder::from_command("account", &wire, &verified, &terms, 11.into(), 10)
                .unwrap();
        let body = prepared.request_body().unwrap();
        assert_eq!(body["quantity"], "2");
        assert_eq!(body["confirmMarginTrade"], false);
        assert_eq!(body["orderId"], released.command_id.to_string());
        let submitted = prepared.submission_event(
            &wire,
            AccountId::from("TBANK_SANDBOX-account"),
            release_id,
            12.into(),
        );
        assert_eq!(submitted.causation_id, release_id);
        assert_eq!(prepared.request_body().unwrap(), body);

        if matches!(kind, OrderType::StopLimit | OrderType::LimitIfTouched) {
            assert_eq!(cached.trigger_instrument_id(), Some(id));
            assert_eq!(released.order_init.trigger_instrument_id, Some(id));
            let initialized = OrderAny::try_from(released.order_init.clone()).unwrap();
            let mut direct = released.clone();
            assert!(
                resolve_local_release(
                    &mut direct,
                    &initialized,
                    &cache.borrow(),
                    client,
                    Environment::Sandbox
                )
                .is_err()
            );
            assert!(
                resolve_local_release(
                    &mut wire,
                    &initialized,
                    &cache.borrow(),
                    client,
                    Environment::Sandbox
                )
                .is_err()
            );
            assert_eq!(body["orderType"], "ORDER_TYPE_LIMIT");
            assert_eq!(cached.time_in_force(), tif);
            assert_eq!(prepared.is_cash_immediate_limit(), tif != TimeInForce::Day);
            assert_eq!(
                body["timeInForce"],
                prepared.instruction().wire_time_in_force()
            );
            prepared.validate().unwrap();
            assert_eq!(prepared.native_price(), Some(Decimal::new(10025, 2)));
        } else {
            assert_eq!(body["orderType"], "ORDER_TYPE_MARKET");
            assert!(body.get("price").is_none());
        }
    }

    #[rstest::rstest]
    #[case::cash(false)]
    #[case::bond(true)]
    fn direct_order_list_denies_every_leg_without_dispatch(#[case] bond: bool) {
        use nautilus_common::{
            cache::CacheView, factories::ExecutionClientFactory,
            messages::execution::SubmitOrderList,
        };
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::{
            events::OrderEventAny,
            financial::TermsBook,
            identifiers::{ClientOrderId, OrderListId, TraderId},
            orders::OrderList,
        };

        use crate::execution_client::{
            TBankReconciliationConfig, TBankSandboxExecutionConfig, TBankSandboxExecutionFactory,
        };

        let (mut verified, terms) = if bond { bond_fixture() } else { fixture() };
        if bond {
            verified.source["instrument"]
                .as_object_mut()
                .unwrap()
                .extend(
                    json!({
                        "uid":"uid", "positionUid":"pos", "ticker":"TEST", "classCode":"TQBR",
                        "exchange":"MOEX", "currency":"rub", "lot":1,
                        "minPriceIncrement":{"nano":10_000_000}, "apiTradeAvailableFlag":true,
                        "placementDate":"1970-01-01T00:00:00.000000001Z",
                        "maturityDate":"1971-01-01T00:00:00Z"
                    })
                    .as_object()
                    .unwrap()
                    .clone(),
                );
        }
        let client = ClientId::from("TBANK");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let original = std::fs::read(&path).unwrap();
        let cache = Rc::new(RefCell::new(Cache::default()));
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let instrument =
            crate::live_instruments::spot_instrument(&verified, Currency::RUB(), Some(&book))
                .unwrap();
        cache.borrow_mut().add_instrument(instrument).unwrap();
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let mut engine = ExecutionEngine::new(clock.clone(), cache.clone(), None);
        let orders = ["first", "second"].map(|id| {
            OrderTestBuilder::new(OrderType::Limit)
                .trader_id(TraderId::from("TRADER-001"))
                .instrument_id(terms.instrument)
                .client_order_id(ClientOrderId::from(id))
                .order_list_id(OrderListId::from("LIST-001"))
                .side(OrderSide::Buy)
                .quantity(Quantity::from(20))
                .price(Price::from("100.25"))
                .build()
        });
        let adapter = TBankSandboxExecutionFactory
            .create(
                TraderId::from("TRADER-001"),
                "TBANK",
                &TBankSandboxExecutionConfig {
                    reconciliation: TBankReconciliationConfig {
                        broker_account: "account".to_owned(),
                        token: "test-token".to_owned().into(),
                        journal_path: path.clone(),
                        timeout_secs: 1,
                        max_operation_pages: 1,
                        instruments: vec![verified],
                    },
                    terms: vec![terms],
                    max_age_ns: 10,
                },
                CacheView::new(cache.clone()),
                clock,
            )
            .unwrap();

        engine.register_client(adapter).unwrap();

        for order in &orders {
            cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(client), true)
                .unwrap();
        }
        let list = SubmitOrderList::new(
            orders[0].trader_id(),
            Some(client),
            orders[0].strategy_id(),
            OrderList::from_orders(&orders, 1.into()),
            orders.iter().map(|o| o.init_event().clone()).collect(),
            None,
            None,
            None,
            UUID4::new(),
            1.into(),
            None,
            None,
        );
        engine.execute(TradingCommand::SubmitOrderList(list));

        let cache = cache.borrow();
        for order in orders {
            let cached = cache.order(&order.client_order_id()).unwrap();
            let OrderEventAny::Denied(denied) = cached.last_event() else {
                panic!("expected direct order list denial");
            };
            assert!(denied.reason.contains("direct order list"));
        }
        assert_eq!(std::fs::read(path).unwrap(), original);
    }

    #[rstest::rstest]
    fn production_release_requires_client_and_stream_readiness() {
        use nautilus_common::{cache::CacheView, factories::ExecutionClientFactory};
        use nautilus_model::identifiers::TraderId;

        use crate::execution_client::{
            TBankProductionExecutionConfig, TBankProductionExecutionFactory,
            TBankReconciliationConfig,
        };

        let (verified, terms) = fixture();
        let client = ClientId::from("TBANK");
        let dir = tempfile::tempdir().unwrap();
        let cache = cash_cache(
            &verified,
            client,
            AccountId::from("TBANK_PRODUCTION-account"),
        );
        let order = OrderTestBuilder::new(OrderType::StopLimit)
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .trigger_price(Price::from("100.00"))
            .price(Price::from("100.25"))
            .time_in_force(TimeInForce::Day)
            .emulation_trigger(TriggerType::BidAsk)
            .build();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".to_owned(),
                token: "test-token".to_owned().into(),
                journal_path: dir.path().join("production.jsonl"),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            },
            instrument: terms.instrument,
            terms: vec![terms],
            additional_instruments: vec![],
            max_age_ns: 10,
        };
        config.create_journal().unwrap();
        let adapter = TBankProductionExecutionFactory
            .create(
                TraderId::from("TRADER-001"),
                "TBANK",
                &config,
                CacheView::new(cache.clone()),
                Rc::new(RefCell::new(VirtualClock::new())),
            )
            .unwrap();
        let check = adapter.order_release_check().unwrap();
        assert!(!check(&cache.borrow(), &order));
        assert!(!adapter.execution_stream_check().unwrap()());
        drop(adapter);
        assert!(!check(&cache.borrow(), &order));
    }

    #[rstest::rstest]
    #[case::registered(false)]
    #[case::default_client(true)]
    fn sandbox_release_check_follows_client_registration(#[case] default_client: bool) {
        use nautilus_common::{cache::CacheView, factories::ExecutionClientFactory};
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::identifiers::{ClientOrderId, OrderListId, TraderId};

        use crate::execution_client::{
            TBankReconciliationConfig, TBankSandboxExecutionConfig, TBankSandboxExecutionFactory,
        };

        let (verified, terms) = fixture();
        let client = ClientId::from("TBANK");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        drop(OrderJournal::create(&path, "account").unwrap());
        let cache = moex_cache(&verified, client);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let mut engine = ExecutionEngine::new(clock.clone(), cache.clone(), None);
        let order = OrderTestBuilder::new(OrderType::StopMarket)
            .instrument_id(terms.instrument)
            .side(OrderSide::Sell)
            .trigger_price(Price::from("98.00"))
            .quantity(Quantity::from(20))
            .emulation_trigger(TriggerType::BidAsk)
            .parent_order_id(ClientOrderId::from("ENTRY"))
            .reduce_only(true)
            .build();
        let stop = OrderTestBuilder::new(OrderType::StopMarket)
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .trigger_price(Price::from("101.00"))
            .quantity(Quantity::from(20))
            .emulation_trigger(TriggerType::BidAsk)
            .build();
        let oco = OrderTestBuilder::new(OrderType::StopLimit)
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .price(Price::from("101.25"))
            .trigger_price(Price::from("101.00"))
            .time_in_force(TimeInForce::Day)
            .emulation_trigger(TriggerType::BidAsk)
            .order_list_id(OrderListId::from("OL-1"))
            .contingency_type(ContingencyType::Oco)
            .linked_order_ids(vec![ClientOrderId::from("OTHER-LEG")])
            .build();
        let adapter = TBankSandboxExecutionFactory
            .create(
                TraderId::from("TRADER-001"),
                "TBANK",
                &TBankSandboxExecutionConfig {
                    reconciliation: TBankReconciliationConfig {
                        broker_account: "account".to_owned(),
                        token: "test-token".to_owned().into(),
                        journal_path: path.clone(),
                        timeout_secs: 1,
                        max_operation_pages: 1,
                        instruments: vec![verified],
                    },
                    terms: vec![terms],
                    max_age_ns: 10,
                },
                CacheView::new(cache.clone()),
                clock,
            )
            .unwrap();

        if default_client {
            engine.register_default_client(adapter);
            assert!(!cache.borrow().can_release_order(None, &order));
        } else {
            engine.register_client(adapter).unwrap();
        }

        for pending in [&stop, &oco] {
            assert!(!cache.borrow().can_release_order(Some(client), pending));
            if default_client {
                assert!(!cache.borrow().can_release_order(None, pending));
            }
            assert!(
                cache
                    .borrow()
                    .can_release_order(Some(ClientId::from("OTHER")), pending)
            );
        }
        assert!(!cache.borrow().can_release_order(Some(client), &order));
        assert!(
            cache
                .borrow()
                .can_release_order(Some(ClientId::from("OTHER")), &order)
        );
        cache.borrow_mut().clear_index();
        assert!(!cache.borrow().can_release_order(Some(client), &order));
        cache.borrow_mut().reset();
        assert!(!cache.borrow().can_release_order(Some(client), &order));
        engine.deregister_client(client).unwrap();
        assert!(cache.borrow().can_release_order(Some(client), &order));
        drop(OrderJournal::reopen(&path, "account").unwrap());
    }

    #[rstest::rstest]
    #[case::sandbox(Environment::Sandbox, 10)]
    #[case::production_scope(Environment::Production, 20)]
    fn cash_reduction_retains_native_target(#[case] environment: Environment, #[case] units: u64) {
        use nautilus_model::{
            enums::{OmsType, TradingState},
            identifiers::{TradeId, VenueOrderId},
            orders::stubs::TestOrderEventStubs,
            position::Position,
        };

        let (verified, terms) = fixture();
        let id = terms.instrument;
        let client = ClientId::from("TBANK");
        let (account, scope) = match environment {
            Environment::Sandbox => (AccountId::from("TBANK_SANDBOX-account"), None),
            Environment::Production => (AccountId::from("TBANK_PRODUCTION-account"), Some(id)),
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = OrderJournal::create_scoped(&path, "account", scope).unwrap();
        if scope.is_some() {
            journal
                .retain_rest_spot_baseline(crate::history_recovery::ReconciledSpotHistory {
                    contract_postings: None,
                    bond_principal: vec![],
                    bond_coupons: vec![],
                    dividends: vec![],
                    transfers: None,
                    account: "account".into(),
                    opened_at: 1.into(),
                    as_of: 10.into(),
                    cash_nanos: 5_000_000_000_000,
                    positions: std::collections::HashMap::new(),
                    executions: vec![],
                    orders: std::collections::HashMap::new(),
                })
                .unwrap();
        }
        let cache = cash_cache(&verified, client, account);
        let parent = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from("entry"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .time_in_force(TimeInForce::Day)
            .build();
        let position_id = nautilus_common::cache::netting_position_id(id, parent.strategy_id());
        cache
            .borrow_mut()
            .add_order(parent.clone(), Some(position_id), Some(client), false)
            .unwrap();
        let mut buy = SubmitOrder::new(
            parent.trader_id(),
            Some(client),
            parent.strategy_id(),
            id,
            parent.client_order_id(),
            parent.init_event().clone(),
            None,
            Some(position_id),
            None,
            UUID4::new(),
            10.into(),
            None,
            None,
        );
        let resolve_entry = |cmd: &mut SubmitOrder| {
            crate::bracket::resolve_cash_order(
                cmd,
                &parent,
                &cache.borrow(),
                client,
                account,
                environment,
                &journal,
            )
        };
        let mut foreign = buy.clone();
        foreign.position_id = Some(PositionId::from("OTHER"));
        assert!(resolve_entry(&mut foreign).is_err());
        assert!(resolve_entry(&mut buy).unwrap().reduction.is_none());
        let entry =
            PreparedOrder::from_command("account", &buy, &verified, &terms, 11.into(), 10).unwrap();

        if environment == Environment::Production {
            let mut foreign = entry.clone();
            foreign.initial_submission_event(
                &buy,
                Environment::Sandbox.account_id("account").unwrap(),
                None,
                12.into(),
            );
            foreign.validate().unwrap();
            assert!(journal.admit_submit(foreign).is_err());
        }
        journal.admit_submit(entry).unwrap();
        let parent = &parent;
        let submitted = TestOrderEventStubs::submitted(parent, account);
        cache.borrow_mut().update_order(&submitted).unwrap();
        let accepted = TestOrderEventStubs::accepted(parent, account, VenueOrderId::from("V-1"));
        cache.borrow_mut().update_order(&accepted).unwrap();
        let accepted = cache
            .borrow()
            .order_owned(&parent.client_order_id())
            .unwrap();
        let instrument =
            crate::live_instruments::spot_instrument(&verified, Currency::RUB(), None).unwrap();
        let fill = TestOrderEventStubs::filled(
            &accepted,
            &instrument,
            Some(TradeId::from("T-ENTRY")),
            Some(position_id),
            Some(Price::from("100.00")),
            Some(Quantity::from(20)),
            None,
            Some("0.01 RUB".parse().unwrap()),
            Some(14.into()),
            Some(account),
        );
        cache.borrow_mut().update_order(&fill).unwrap();
        let position = Position::new(&instrument, fill.into());
        cache
            .borrow_mut()
            .add_position(&position, OmsType::Netting)
            .unwrap();

        let sale = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .client_order_id(ClientOrderId::from("exit"))
            .side(OrderSide::Sell)
            .quantity(Quantity::from(units))
            .price(Price::from("101.00"))
            .time_in_force(TimeInForce::Day)
            .reduce_only(true)
            .build();
        let key = sale.client_order_id();
        let command = SubmitOrder::new(
            sale.trader_id(),
            Some(client),
            sale.strategy_id(),
            id,
            key,
            sale.init_event().clone(),
            None,
            Some(position_id),
            None,
            UUID4::new(),
            16.into(),
            None,
            None,
        );
        cache
            .borrow_mut()
            .add_order(sale.clone(), Some(position_id), Some(client), false)
            .unwrap();
        let resolve = |cmd: &mut SubmitOrder, journal: &OrderJournal, env| {
            crate::bracket::resolve_cash_order(
                cmd,
                &sale,
                &cache.borrow(),
                client,
                account,
                env,
                journal,
            )
        };
        assert!(resolve(&mut command.clone(), &journal, environment).is_err());
        let (_, refresh) =
            settle_cash_entry(&cache.borrow(), &mut journal, parent, client, account);
        cache.borrow_mut().update_account_state(&refresh).unwrap();
        drop(journal);
        let mut journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        let wrong_env = if scope.is_some() {
            Environment::Sandbox
        } else {
            Environment::Production
        };
        assert!(resolve(&mut command.clone(), &journal, wrong_env).is_err());
        let mut wrong = command.clone();
        wrong.position_id = None;
        assert!(resolve(&mut wrong, &journal, environment).is_err());
        wrong.position_id = Some(PositionId::from("UNKNOWN"));
        assert!(resolve(&mut wrong, &journal, environment).is_err());
        let mut wrong = command.clone();
        wrong.strategy_id = StrategyId::from("OTHER-001");
        assert!(resolve(&mut wrong, &journal, environment).is_err());
        let mut wrong = command.clone();
        wrong.order_init.quantity = Quantity::from(30);
        assert!(resolve(&mut wrong, &journal, environment).is_err());
        let mut wrong = command.clone();
        wrong.order_init.order_side = OrderSide::Buy;
        assert!(resolve(&mut wrong, &journal, environment).is_err());

        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(VirtualClock::new()));
        let mut portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        portfolio.initialize_positions();
        let mut risk =
            RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache.clone());
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        risk.set_trading_state(TradingState::Reducing);
        risk.execute(TradingCommand::SubmitOrder(command));
        let messages = execution.get_messages();
        let [TradingCommand::SubmitOrder(admitted)] = messages.as_slice() else {
            panic!("expected risk-admitted sale, received {messages:?}")
        };
        let mut wire = admitted.clone();
        assert!(
            PreparedOrder::from_command("account", &wire, &verified, &terms, 17.into(), 10)
                .is_err()
        );
        let admission = resolve(&mut wire, &journal, environment).unwrap();
        assert_eq!(admission.release_id, None);
        let mut intent =
            PreparedOrder::from_command("account", &wire, &verified, &terms, 17.into(), 10)
                .unwrap();
        let event = admission.submission_event(&mut intent, &wire, account, 18.into());
        assert_eq!(intent.direct_submission(), Some(event));
        assert_eq!(event.account_id, account);
        assert_eq!(event.causation_id, Some(sale.init_id()));
        assert!(cache.borrow().order(&key).unwrap().is_reduce_only());
        assert_eq!(intent.request_body().unwrap()["confirmMarginTrade"], false);
        let request = intent.request_id();
        journal.admit_submit(intent).unwrap();
        let submitted = OrderEventAny::Submitted(event);
        cache.borrow_mut().update_order(&submitted).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
        let retained = journal.order(request).unwrap();
        assert_eq!(retained.reduction, Some((sale.strategy_id(), position_id)));
        let mut replacement = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            key,
            &verified,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(units),
            Some(Decimal::from(102)),
            18.into(),
            10,
        )
        .unwrap();
        assert!(replacement.validate_replacement(retained).is_err());
        replacement.reduction = Some((sale.strategy_id(), PositionId::from("OTHER")));
        assert!(replacement.validate_replacement(retained).is_err());
        replacement.reduction = retained.reduction;
        replacement.validate_replacement(retained).unwrap();
        let mut active = cache.borrow().try_order_owned(&key).unwrap();
        active
            .apply(TestOrderEventStubs::accepted(
                &active,
                account,
                VenueOrderId::from("V-2"),
            ))
            .unwrap();
        let resize = |qty: u64| {
            let cmd = ModifyOrder::new(
                active.trader_id(),
                Some(client),
                active.strategy_id(),
                id,
                key,
                active.venue_order_id(),
                Some(Quantity::from(qty)),
                None,
                None,
                UUID4::new(),
                18.into(),
                None,
                None,
                None,
            );
            retained.prepare_replacement(&cmd, &active, &verified, &terms, 19.into(), 10)
        };
        assert!(resize(30).is_err());
        assert!(resize(0).is_err());

        if units == 20 {
            let smaller = resize(10).unwrap();
            assert_eq!(smaller.lots(), 1);
            assert_eq!(smaller.reduction, retained.reduction);
            assert_eq!(smaller.native_price(), retained.native_price());
        }
        let observed = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "V-2".into(),
            status: BrokerOrderStatus::New,
            lots_requested: retained.lots(),
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 19.into(),
            order_date: Some(18.into()),
        };
        assert!(
            crate::reports::order_report(account, retained, &observed)
                .unwrap()
                .reduce_only
        );
        let snapshots = crate::recovery::capture_retained_orders(
            &journal,
            &cache.borrow(),
            account,
            sale.trader_id(),
            client,
            None,
        )
        .unwrap();
        assert_eq!(snapshots.len(), 2);
        let restored = cash_cache(&verified, client, account);
        let mut restored = restored.borrow_mut();

        for (_, order) in snapshots {
            let target = (order.client_order_id() == key).then(|| PositionId::from("OTHER"));
            restored
                .add_order(order, target, Some(client), false)
                .unwrap();
        }
        assert!(
            crate::recovery::capture_retained_orders(
                &journal,
                &restored,
                account,
                sale.trader_id(),
                client,
                None
            )
            .is_err()
        );
    }

    fn amend_bracket(
        entry: Entry,
        cache: &mut Cache,
        mut journal: OrderJournal,
        path: &std::path::Path,
        parent: &OrderAny,
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
    ) -> OrderJournal {
        use nautilus_model::{events::OrderUpdated, orders::stubs::TestOrderEventStubs};

        use crate::{
            bracket::verify_bracket_amendment, execution_client::retained_replacement_updates,
        };
        let client = ClientId::from("TBANK");
        let account = parent.account_id().unwrap();
        let id = parent.client_order_id();
        let request_id = journal.request_for_client(id).unwrap();
        let resize_child = |child, quantity, trigger| {
            OrderEventAny::Updated(OrderUpdated::new(
                parent.trader_id(),
                parent.strategy_id(),
                parent.instrument_id(),
                child,
                quantity,
                UUID4::new(),
                13.into(),
                13.into(),
                false,
                None,
                None,
                None,
                trigger,
                None,
                false,
                None,
            ))
        };
        let mut prior = BrokerOrderObservation {
            request_id,
            venue_order_id: "V-1".into(),
            status: BrokerOrderStatus::New,
            lots_requested: journal.order(request_id).unwrap().lots(),
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(13.into()),
        };
        journal.observe(prior.clone()).unwrap();

        for (i, (price, venue)) in [("100.15", "V-2"), ("100.05", "V-3")]
            .into_iter()
            .enumerate()
        {
            let passive = matches!(entry, Entry::Passive(step) | Entry::PassiveReduction(step) if i == step)
                || matches!(entry, Entry::RaiseTwice);
            let price = match (entry, i) {
                (Entry::RaiseTwice, 1) => "100.45",
                _ if passive => "100.35",
                _ => price,
            };
            let reduce = matches!(entry, Entry::Reduced(step) | Entry::PassiveReduction(step) if i == step)
                || matches!(entry, Entry::Passive(1)) && i == 0;
            let native = cache.order_owned(&id).unwrap();
            verify_bracket_amendment(&journal, &native, cache, client, account).unwrap();
            let command = ModifyOrder::new(
                native.trader_id(),
                Some(client),
                native.strategy_id(),
                native.instrument_id(),
                id,
                native.venue_order_id(),
                reduce.then(|| parent.quantity() - Quantity::from(10)),
                (passive || !reduce || i != 0).then(|| Price::from(price)),
                None,
                UUID4::new(),
                13.into(),
                None,
                None,
                None,
            );
            let original = &journal.order(prior.request_id).unwrap().clone();
            let prepare = |cmd: &ModifyOrder| {
                original.prepare_replacement(cmd, &native, verified, terms, 13.into(), 10)
            };
            let mut resize = command.clone();
            resize.quantity = Some(native.quantity() + Quantity::from(10));
            assert!(prepare(&resize).is_err());
            let mut crossed = command.clone();
            crossed.price = Some(Price::from("98.00"));
            let invalid = prepare(&crossed);
            let revised = if passive {
                assert!(prepare(&command).is_err());
                let candidate = |price: &str| {
                    let mut change = command.clone();
                    change.price = Some(Price::from(price));
                    let mut order = original
                        .replacement_candidate(&change, &native, verified, terms, 13.into(), 10)
                        .unwrap();
                    let quote = QuoteTick::new_checked(
                        native.instrument_id(),
                        Price::from("102.00"),
                        Price::from("102.05"),
                        Quantity::from(10),
                        Quantity::from(10),
                        13.into(),
                        13.into(),
                    )
                    .unwrap();
                    order.retain_reprice_book(
                        prior.request_id,
                        &[prior.request_id],
                        account,
                        quote,
                        13.into(),
                        1,
                    );
                    order
                };
                assert!(
                    journal
                        .admit_replace(prior.request_id, candidate("102.00"))
                        .is_err()
                );
                let mut stale = candidate(price);
                stale.reprice_book.as_mut().unwrap().quote.ts_event = 11.into();
                assert!(journal.admit_replace(prior.request_id, stale).is_err());

                if matches!(entry, Entry::RaiseTwice) && i == 1 {
                    let mut replay = candidate(price);
                    replay.reprice_book = original.reprice_book.clone();
                    assert!(journal.admit_replace(prior.request_id, replay).is_err());
                }
                let mut unbound = candidate(price);
                unbound.reprice_book.as_mut().unwrap().account_id = None;
                assert!(journal.admit_replace(prior.request_id, unbound).is_err());
                candidate(price)
            } else {
                prepare(&command).unwrap()
            };
            let lots = prior.lots_requested - i64::from(reduce);
            assert_eq!(revised.lots(), lots);
            let body = revised
                .replace_body(original, &prior.venue_order_id)
                .unwrap();
            assert_eq!(body["orderId"], prior.venue_order_id);
            assert_eq!(body["quantity"], lots.to_string());
            assert_eq!(body["confirmMarginTrade"], false);
            let mut forged = revised.clone();
            forged.price_nanos = Some(97_000_000_000);
            assert!(journal.admit_replace(prior.request_id, forged).is_err());

            if prior.venue_order_id == "V-1" {
                assert!(invalid.is_err());
            } else {
                // Only the journal has access to the first stop on a later revision.
                let crossed = invalid.unwrap();
                let result = if reduce {
                    journal.admit_bracket_reduction(
                        prior.request_id,
                        crossed,
                        parent.order_list_id().unwrap(),
                        parent.init_id(),
                    )
                } else {
                    journal.admit_replace(prior.request_id, crossed)
                };
                assert!(result.is_err());
            }

            if reduce {
                let list = parent.order_list_id().unwrap();
                assert!(
                    journal
                        .admit_replace(prior.request_id, revised.clone())
                        .is_err()
                );
                assert!(
                    journal
                        .admit_bracket_reduction(
                            prior.request_id,
                            revised.clone(),
                            list,
                            UUID4::new()
                        )
                        .is_err()
                );
                journal
                    .admit_bracket_reduction(prior.request_id, revised, list, parent.init_id())
                    .unwrap();
            } else {
                journal.admit_replace(prior.request_id, revised).unwrap();
            }
            drop(journal);
            journal = OrderJournal::reopen(path, "account").unwrap();
            assert!(verify_bracket_amendment(&journal, &native, cache, client, account).is_err());
            let next = BrokerOrderObservation {
                request_id: command.command_id,
                venue_order_id: venue.into(),
                lots_requested: lots,
                ..prior.clone()
            };
            journal.observe(next.clone()).unwrap();
            assert!(journal.confirm_replace(next.request_id).is_err());
            prior.status = BrokerOrderStatus::Cancelled;
            journal.observe(prior).unwrap();
            journal.confirm_replace(next.request_id).unwrap();
            assert!(journal.verify_working_limits(&[next.request_id]).is_err());
            assert!(verify_bracket_amendment(&journal, &native, cache, client, account).is_err());
            let updates = retained_replacement_updates(&journal, next.request_id, &native).unwrap();
            assert_eq!(updates.len(), 1);
            let applied = cache.update_order(&updates[0]).unwrap();
            assert_eq!(applied.price(), command.price.or(native.price()));
            assert_eq!(
                applied.quantity(),
                command.quantity.unwrap_or(native.quantity())
            );
            // OrderManager mirrors a quantity change onto the initialized
            // children before any fills. A price-only update leaves them alone.
            if reduce {
                let quantity = applied.quantity();

                for &child in parent.linked_order_ids().unwrap() {
                    cache
                        .update_order(&resize_child(child, quantity, None))
                        .unwrap();
                }
                let current = cache.order_owned(&id).unwrap();
                verify_bracket_amendment(&journal, &current, cache, client, account).unwrap();
            }
            prior = next;
        }
        drop(journal);
        let journal = OrderJournal::reopen(path, "account").unwrap();
        let mut restored = parent.clone();
        let updates = retained_replacement_updates(&journal, prior.request_id, &restored).unwrap();
        assert_eq!(updates.len(), 2);

        for update in updates {
            restored.apply(update).unwrap();
        }
        assert_eq!(
            restored.quantity(),
            if matches!(
                entry,
                Entry::Reduced(_) | Entry::Passive(1) | Entry::PassiveReduction(_)
            ) {
                parent.quantity() - Quantity::from(10)
            } else {
                parent.quantity()
            }
        );
        let expected_price = match entry {
            Entry::Passive(1) | Entry::PassiveReduction(1) => "100.35",
            Entry::RaiseTwice => "100.45",
            _ => "100.05",
        };
        assert_eq!(restored.price(), Some(Price::from(expected_price)));
        assert!(
            retained_replacement_updates(&journal, prior.request_id, &restored)
                .unwrap()
                .is_empty()
        );
        let mut snapshot = Cache::default();
        snapshot
            .add_order(restored.clone(), None, Some(client), false)
            .unwrap();
        let children = restored.linked_order_ids().unwrap();

        for child in children {
            snapshot
                .add_order(cache.order_owned(child).unwrap(), None, Some(client), false)
                .unwrap();
        }
        verify_bracket_amendment(&journal, &restored, &snapshot, client, account).unwrap();

        let capture = |cache: &Cache| {
            crate::recovery::capture_retained_orders(
                &journal,
                cache,
                account,
                restored.trader_id(),
                client,
                None,
            )
        };
        capture(&snapshot).unwrap();

        for (quantity, trigger) in [
            (restored.quantity() + Quantity::from(10), None),
            (Quantity::from(5), None),
            (restored.quantity(), Some(Price::from("99.00"))),
        ] {
            let mut changed = Cache::default();
            changed
                .add_order(restored.clone(), None, Some(client), false)
                .unwrap();
            for child in children {
                let order = snapshot.order_owned(child).unwrap();
                let original = OrderAny::try_from(order.init_event().clone()).unwrap();
                changed
                    .add_order(original, None, Some(client), false)
                    .unwrap();
            }
            verify_bracket_amendment(&journal, &restored, &changed, client, account).unwrap();
            changed
                .update_order(&resize_child(children[0], quantity, trigger))
                .unwrap();
            assert!(
                capture(&changed)
                    .unwrap_err()
                    .to_string()
                    .contains("unconfirmed bracket protection resize")
            );
            let error = verify_bracket_amendment(&journal, &restored, &changed, client, account)
                .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("unconfirmed bracket protection resize")
            );
        }
        let stop = snapshot.order_owned(&children[0]).unwrap();
        let canceled = TestOrderEventStubs::canceled(&stop, account, None);
        snapshot.update_order(&canceled).unwrap();
        assert!(capture(&snapshot).is_err());
        assert!(verify_bracket_amendment(&journal, &restored, &snapshot, client, account).is_err());
        journal
    }

    fn settle_cash_entry(
        cache: &Cache,
        journal: &mut OrderJournal,
        parent: &OrderAny,
        client: ClientId,
        account: AccountId,
    ) -> (CashCut, AccountState) {
        use crate::reports::{AllocatedTradeCost, MatchedCosts};

        let id = parent.client_order_id();
        let request = journal.request_for_client(id).unwrap();
        let venue = cache
            .order(&id)
            .unwrap()
            .venue_order_id()
            .unwrap()
            .to_string();
        let initial =
            crate::recovery::reported_rub_balance(&cache.account(&account).unwrap()).unwrap();
        let pending = CashCut::capture(journal, initial);
        let ready = |cut: &CashCut, journal: &OrderJournal, cache: &Cache| {
            cut.allows_release(
                journal,
                cache,
                account,
                parent.trader_id(),
                client,
                Some(id),
            )
        };
        assert!(!ready(&pending, journal, cache));
        let rub = Currency::RUB();
        let fee = ExactMoney {
            amount_nanos: 10_000_000,
            currency: rub,
        };
        let requested = journal.order(request).unwrap().lots();
        let canceled = cache.order(&id).unwrap().status() == OrderStatus::Canceled;
        let lots = if canceled { 1 } else { requested };
        let stage = BrokerFillStage {
            trade_id: "T-ENTRY".into(),
            lots,
            price: ExactMoney {
                amount_nanos: 100_000_000_000,
                currency: rub,
            },
            execution_at: 14.into(),
        };
        let mut observation = BrokerOrderObservation {
            request_id: request,
            venue_order_id: venue.clone(),
            status: BrokerOrderStatus::Filled,
            lots_requested: requested,
            lots_executed: lots,
            actual_commission: Some(fee),
            stages: vec![stage.clone()],
            observed_at: 15.into(),
            order_date: Some(13.into()),
        };

        if canceled {
            let partial = BrokerOrderObservation {
                status: BrokerOrderStatus::Partial,
                actual_commission: None,
                observed_at: 14.into(),
                ..observation.clone()
            };
            journal.observe(partial).unwrap();
            assert_eq!(journal.pending(), [request]);
            assert!(!ready(&CashCut::capture(journal, initial), journal, cache));
            observation.status = BrokerOrderStatus::Cancelled;
        }
        journal.observe(observation).unwrap();
        assert!(!ready(&CashCut::capture(journal, initial), journal, cache));
        journal
            .retain_costs(
                request,
                MatchedCosts {
                    bond_cash: None,
                    operation_id: venue,
                    costs: vec![AllocatedTradeCost {
                        stage,
                        commission: fee,
                    }],
                },
            )
            .unwrap();
        assert!(!ready(&pending, journal, cache));
        let cash = match lots {
            1 => Money::from("3999.99 RUB"),
            2 => Money::from("2999.99 RUB"),
            _ => panic!("unexpected fill size"),
        };
        let balance = AccountBalance::new_checked(cash, Money::zero(rub), cash).unwrap();
        let settled = CashCut::capture(journal, balance);
        assert!(!ready(&settled, journal, cache));
        assert!(!settled.allows_release(journal, cache, account, parent.trader_id(), client, None));
        let event = crate::recovery::cash_refresh_event(
            &cache.account(&account).unwrap(),
            balance,
            16.into(),
        )
        .unwrap()
        .unwrap();
        (settled, event)
    }

    #[rstest::rstest]
    #[case("97.99")]
    #[case("98.00")]
    #[case("102.00")]
    #[case("102.01")]
    fn cash_bracket_limit_must_be_inside_protective_levels(#[case] price: &str) {
        let (verified, terms) = fixture();
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let dir = tempfile::tempdir().unwrap();
        let journal = OrderJournal::create(&dir.path().join("orders.jsonl"), "account").unwrap();
        let cache = moex_cache(&verified, client);
        let orders = cash_bracket(
            terms.instrument,
            Rc::new(RefCell::new(VirtualClock::new())),
            Some(Price::from(price)),
        );

        for order in &orders {
            cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(client), false)
                .unwrap();
        }
        let parent = &orders[0];
        let mut command = SubmitOrder::from_order(
            parent,
            parent.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            10.into(),
        );
        let err = crate::bracket::resolve_cash_order(
            &mut command,
            parent,
            &cache.borrow(),
            client,
            account,
            Environment::Sandbox,
            &journal,
        )
        .unwrap_err();
        assert!(
            err.to_string()
                .contains("invalid cash bracket trigger levels")
        );
        assert_eq!(command.order_init, *parent.init_event());
        assert!(journal.requests().is_empty());
    }

    #[rstest::rstest]
    #[case::stop("98.00", 1, false, false, None, false)]
    #[case::take("102.00", 2, false, false, None, false)]
    #[case::restart("98.00", 1, true, false, None, false)]
    #[case::partial_active("98.00", 1, false, true, None, false)]
    #[case::partial_canceled_restart("98.00", 1, true, true, None, false)]
    #[case::defer_stop("98.00", 1, false, true, Some("98.00"), false)]
    #[case::defer_take_after_restart("102.00", 2, true, true, Some("102.00"), false)]
    #[case::settle_cash("98.00", 1, false, false, Some("98.00"), false)]
    #[case::stop_already_crossed("98.00", 1, true, false, Some("98.00"), false)]
    #[case::price_recovers("98.00", 1, false, true, Some("100.00"), false)]
    #[case::second_fill("102.00", 2, false, true, Some("102.00"), true)]
    fn cash_bracket_preserves_native_ownership(
        #[case] bid: &str,
        #[case] leg: usize,
        #[case] restart: bool,
        #[case] partial: bool,
        #[case] terminal_bid: Option<&str>,
        #[case] complete: bool,
        #[values(false, true)] limit: bool,
    ) {
        run_cash_bracket(
            bid,
            leg,
            restart,
            partial,
            terminal_bid,
            complete,
            if limit { Entry::Limit } else { Entry::Market },
        );
    }

    #[rstest::rstest]
    #[case("98.00", 1)]
    #[case("102.00", 2)]
    fn cash_bracket_preserves_exits_after_two_replacements(#[case] bid: &str, #[case] leg: usize) {
        run_cash_bracket(bid, leg, false, false, Some(bid), false, Entry::Repriced);
    }

    #[rstest::rstest]
    #[case("98.00", 1)]
    #[case("102.00", 2)]
    fn cash_bracket_passive_repricing_preserves_exits(
        #[case] bid: &str,
        #[case] leg: usize,
        #[values(0, 1)] step: usize,
        #[values(false, true)] restart: bool,
    ) {
        run_cash_bracket(
            bid,
            leg,
            restart,
            false,
            Some(bid),
            false,
            Entry::Passive(step),
        );
    }

    #[rstest::rstest]
    #[case("98.00", 1)]
    #[case("102.00", 2)]
    fn cash_bracket_passive_reduction_recovers_protected_quantity(
        #[case] bid: &str,
        #[case] leg: usize,
        #[values(0, 1)] step: usize,
        #[values(false, true)] partial: bool,
    ) {
        run_cash_bracket(
            bid,
            leg,
            true,
            partial,
            Some(bid),
            false,
            Entry::PassiveReduction(step),
        );
    }

    #[rstest::rstest]
    #[case("98.00", 1)]
    #[case("102.00", 2)]
    fn cash_bracket_rechecks_passive_book_on_each_revision(#[case] bid: &str, #[case] leg: usize) {
        run_cash_bracket(bid, leg, true, false, Some(bid), false, Entry::RaiseTwice);
    }

    #[rstest::rstest]
    #[case("98.00", 1)]
    #[case("102.00", 2)]
    fn cash_bracket_releases_only_reduced_fills(
        #[case] bid: &str,
        #[case] leg: usize,
        #[values(0, 1)] step: usize,
        #[values(false, true)] restart: bool,
    ) {
        run_cash_bracket(
            bid,
            leg,
            restart,
            false,
            Some(bid),
            false,
            Entry::Reduced(step),
        );
    }

    #[rstest::rstest]
    #[case("98.00", 1)]
    #[case("102.00", 2)]
    fn cash_bracket_restores_partial_fill_after_reduction_and_cancel(
        #[case] bid: &str,
        #[case] leg: usize,
        #[values(0, 1)] step: usize,
    ) {
        // Three lots submitted, two after replacement, one filled. The
        // remaining lot was canceled before restart.
        run_cash_bracket(bid, leg, true, true, Some(bid), false, Entry::Reduced(step));
    }

    #[derive(Clone, Copy)]
    enum Entry {
        Market,
        Limit,
        Repriced,
        Passive(usize),
        PassiveReduction(usize),
        RaiseTwice,
        Reduced(usize),
    }

    fn run_cash_bracket(
        bid: &str,
        leg: usize,
        restart: bool,
        partial: bool,
        terminal_bid: Option<&str>,
        complete: bool,
        entry_kind: Entry,
    ) {
        use nautilus_common::messages::execution::SubmitOrderList;
        use nautilus_execution::order_emulator::config::OrderEmulatorConfig;
        use nautilus_model::{
            enums::OmsType,
            identifiers::{PositionId, TradeId, VenueOrderId},
            orders::{OrderList, stubs::TestOrderEventStubs},
            position::Position,
        };

        use crate::bracket::resolve_cash_order;

        let defer = terminal_bid.is_some();
        let reduced = matches!(
            entry_kind,
            Entry::Reduced(_) | Entry::Passive(1) | Entry::PassiveReduction(_)
        );
        let canceled_before_restart = restart && partial && (!defer || reduced);
        let settle = defer
            && (reduced
                || matches!(entry_kind, Entry::Passive(_) | Entry::RaiseTwice)
                || (!partial && !restart));

        let (verified, terms) = fixture();
        let id = terms.instrument;
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let clock = observed_instrument_clock(&verified);
        let cache = moex_cache(&verified, client);
        let limit = !matches!(entry_kind, Entry::Market);
        let orders = sized_cash_bracket(
            id,
            clock.clone(),
            limit.then(|| Price::from("100.25")),
            Quantity::from(if partial && reduced { 30 } else { 20 }),
        );
        let list = OrderList::from_orders(&orders, 0.into());
        let command = SubmitOrderList::new(
            orders[0].trader_id(),
            Some(client),
            orders[0].strategy_id(),
            list.clone(),
            orders.iter().map(|o| o.init_event().clone()).collect(),
            None,
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
            None,
        );
        cache.borrow_mut().add_order_list(list).unwrap();

        for order in &orders {
            cache
                .borrow_mut()
                .add_order(order.clone(), None, Some(client), false)
                .unwrap();
        }
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let risk = Rc::new(RefCell::new(RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio,
            clock.clone(),
            cache.clone(),
        )));
        RiskEngine::register_msgbus_handlers(&risk);
        let policy = OrderEmulatorConfig::builder()
            .serialize_oco_releases(true)
            .require_closed_oto_parent(defer)
            .build();
        let mut emulator = OrderEmulator::with_config(clock.clone(), cache.clone(), policy.clone());
        let quote = |bid: &str| {
            let tick = QuoteTick::new(
                id,
                Price::from(bid),
                Price::from("102.10"),
                Quantity::from(40),
                Quantity::from(40),
                10.into(),
                10.into(),
            );
            cache.borrow_mut().add_quote(tick).unwrap();
            tick
        };
        emulator.on_quote_tick(quote("100.00"));
        emulator.execute(TradingCommand::SubmitOrderList(command));
        let messages = execution.get_messages();
        let [TradingCommand::SubmitOrder(entry)] = messages.as_slice() else {
            panic!("expected a single entry, received {messages:?}")
        };
        let mut wire = entry.clone();
        let parent = &orders[0];
        let resolve = |cmd: &mut SubmitOrder, journal: &OrderJournal, env| {
            let order = cache.borrow().order_owned(&cmd.client_order_id).unwrap();
            resolve_cash_order(cmd, &order, &cache.borrow(), client, account, env, journal)
        };
        assert!(resolve(&mut entry.clone(), &journal, Environment::Production).is_err());
        let mut foreign = entry.clone();
        foreign.client_id = Some(ClientId::from("OTHER"));
        assert!(resolve(&mut foreign, &journal, Environment::Sandbox).is_err());
        let admission = resolve(&mut wire, &journal, Environment::Sandbox).unwrap();
        assert_eq!(admission.release_id, None);
        let mut prepared =
            PreparedOrder::from_command("account", &wire, &verified, &terms, 11.into(), 10)
                .unwrap();
        let event = admission.submission_event(&mut prepared, &wire, account, 12.into());
        assert!(prepared.direct_submission().is_none());
        assert_eq!(event.causation_id, Some(parent.init_id()));

        if limit {
            let body = prepared.request_body().unwrap();
            assert_eq!(body["orderType"], "ORDER_TYPE_LIMIT");
            assert_eq!(body["timeInForce"], "TIME_IN_FORCE_DAY");
            assert_eq!(body["quantity"], if partial && reduced { "3" } else { "2" });
            assert_eq!(body["price"], json!({"units": "100", "nano": 250_000_000}));
            let mut revised = prepared.clone();
            revised.request_id = UUID4::new();
            revised.bracket_submission = None;
            assert!(revised.validate_replacement(&prepared).is_err());
            let mut crossed = prepared.clone();
            let exits = &mut crossed.bracket_submission.as_mut().unwrap().exits;
            let take = exits
                .iter_mut()
                .find(|exit| exit.kind == OrderType::MarketIfTouched)
                .unwrap();
            take.trigger = Price::from("100.25");
            assert!(crossed.validate().is_err());
            assert_eq!(body["confirmMarginTrade"], false);
        }

        assert_eq!(prepared.side(), OrderSide::Buy);
        let verify = |intent| {
            crate::recovery::verify_cash_submission(
                intent,
                parent,
                &cache.borrow(),
                parent.trader_id(),
                client,
                account,
            )
        };
        verify(&prepared).unwrap();
        let mut changed = prepared.clone();
        changed.bracket_submission.as_mut().unwrap().exits[0].init_id = UUID4::new();
        assert!(verify(&changed).is_err());
        let mut changed = prepared.clone();
        let exit = &mut changed.bracket_submission.as_mut().unwrap().exits[0];
        exit.trigger = Price::from("99.50");
        changed.validate().unwrap();
        assert!(verify(&changed).is_err());
        let mut duplicated = prepared.clone();
        let exits = &mut duplicated.bracket_submission.as_mut().unwrap().exits;
        exits[1] = exits[0];
        assert!(duplicated.validate().is_err());
        assert_eq!(prepared.retained_event(parent).unwrap(), Some(event));
        journal.admit_submit(prepared).unwrap();
        let rows = journal.order_submissions().unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(
            rows[0].source,
            crate::order_journal::SubmissionSource::BracketEntry
        );
        assert_eq!(rows[0].order_list_id, parent.order_list_id());
        assert_eq!(rows[0].submitted, Some(event));
        assert_eq!(rows[0].release_id(), None);
        let submitted = OrderEventAny::Submitted(event);
        cache.borrow_mut().update_order(&submitted).unwrap();
        let accepted = TestOrderEventStubs::accepted(parent, account, VenueOrderId::from("V-1"));
        cache.borrow_mut().update_order(&accepted).unwrap();
        let accepted = cache
            .borrow()
            .order_owned(&parent.client_order_id())
            .unwrap();

        let accepted = if matches!(
            entry_kind,
            Entry::Repriced
                | Entry::Passive(_)
                | Entry::RaiseTwice
                | Entry::Reduced(_)
                | Entry::PassiveReduction(_)
        ) {
            journal = amend_bracket(
                entry_kind,
                &mut cache.borrow_mut(),
                journal,
                &path,
                &accepted,
                &verified,
                &terms,
            );
            cache
                .borrow()
                .order_owned(&parent.client_order_id())
                .unwrap()
        } else {
            accepted
        };
        let instrument =
            crate::live_instruments::spot_instrument(&verified, Currency::RUB(), None).unwrap();
        let position_id = PositionId::from("P-ENTRY");
        let fill = TestOrderEventStubs::filled(
            &accepted,
            &instrument,
            Some(TradeId::from("T-ENTRY")),
            Some(position_id),
            Some(Price::from("100.00")),
            Some(Quantity::from(if partial || reduced { 10 } else { 20 })),
            None,
            Some(if settle {
                "0.01 RUB".parse().unwrap()
            } else {
                Money::zero(Currency::RUB())
            }),
            Some(14.into()),
            Some(account),
        );
        cache.borrow_mut().update_order(&fill).unwrap();
        let position = Position::new(&instrument, fill.clone().into());
        cache
            .borrow_mut()
            .add_position(&position, OmsType::Netting)
            .unwrap();

        if canceled_before_restart {
            let cancel =
                TestOrderEventStubs::canceled(&accepted, account, accepted.venue_order_id());
            cache.borrow_mut().update_order(&cancel).unwrap();
        }

        if restart {
            emulator.on_dispose();
            drop(journal);
            journal = OrderJournal::reopen(&path, "account").unwrap();

            if defer {
                quote(bid);
            }
            emulator = OrderEmulator::with_config(clock, cache.clone(), policy);
        }
        let settlement = settle
            .then(|| settle_cash_entry(&cache.borrow(), &mut journal, parent, client, account));
        let journal = Rc::new(journal);

        if let Some((cut, _)) = &settlement {
            let retained = Rc::clone(&journal);
            let cut = cut.clone();
            cache.borrow_mut().set_order_release_check(
                client,
                Some(Box::new(move |cache, order| {
                    cut.allows_release(
                        &retained,
                        cache,
                        account,
                        order.trader_id(),
                        client,
                        Some(order.parent_order_id().unwrap()),
                    )
                })),
            );
            quote(bid);
        }

        if restart {
            emulator.on_start().unwrap();
        } else {
            emulator.on_event(&fill);
        }
        let tick = quote(bid);

        if let Some((cut, account_event)) = settlement {
            emulator.on_quote_tick(tick);
            assert_eq!(execution.get_messages().len(), 1);
            cache
                .borrow_mut()
                .update_account_state(&account_event)
                .unwrap();
            assert!(cut.allows_release(
                &journal,
                &cache.borrow(),
                account,
                parent.trader_id(),
                client,
                None
            ));
            assert!(!cut.allows_release(
                &journal,
                &cache.borrow(),
                account,
                parent.trader_id(),
                ClientId::from("OTHER"),
                Some(parent.client_order_id())
            ));
            emulator.on_quote_tick(quote("100.00"));
            assert_eq!(execution.get_messages().len(), 1);
            emulator.on_quote_tick(tick);
        }

        if defer && partial && !canceled_before_restart {
            emulator.on_quote_tick(tick);
            emulator.on_quote_tick(tick);
            assert_eq!(execution.get_messages().len(), 1);

            for child in &orders[1..] {
                let held = cache
                    .borrow()
                    .order_owned(&child.client_order_id())
                    .unwrap();
                assert!(held.is_emulated());
                assert_eq!(held.quantity(), Quantity::from(10));
            }
            emulator.on_quote_tick(quote(terminal_bid.unwrap()));
            let terminal = if complete {
                TestOrderEventStubs::filled(
                    &accepted,
                    &instrument,
                    Some(TradeId::from("SECOND")),
                    Some(position_id),
                    Some(Price::from("100.00")),
                    Some(Quantity::from(10)),
                    None,
                    Some(Money::zero(Currency::RUB())),
                    None,
                    Some(account),
                )
            } else {
                TestOrderEventStubs::canceled(&accepted, account, accepted.venue_order_id())
            };
            cache.borrow_mut().update_order(&terminal).unwrap();
            if complete {
                cache
                    .borrow_mut()
                    .update_position_from_fill(position_id, &terminal.clone().into())
                    .unwrap();
            }
            emulator.on_event(&terminal);
        }

        if let Some(price) = terminal_bid {
            assert_eq!(
                execution.get_messages().len(),
                if price == bid { 2 } else { 1 }
            );
        }
        emulator.on_quote_tick(tick);
        emulator.on_quote_tick(tick);
        let messages = execution.get_messages();
        let [_, TradingCommand::SubmitOrder(exit)] = messages.as_slice() else {
            panic!("expected just one protective release, received {messages:?}")
        };
        // A triggered exit is now a market order, but its original protective
        // terms must still verify when the entry is read on a later restart.
        let request = journal
            .request_for_client(parent.client_order_id())
            .unwrap();
        let recovered = cache
            .borrow()
            .order_owned(&parent.client_order_id())
            .unwrap();
        crate::recovery::verify_cash_submission(
            journal.submission_intent(request).unwrap(),
            &recovered,
            &cache.borrow(),
            parent.trader_id(),
            client,
            account,
        )
        .unwrap();
        assert_eq!(exit.client_order_id, orders[leg].client_order_id());
        assert_eq!(exit.position_id, Some(position_id));
        assert!(exit.order_init.reduce_only);
        assert!(resolve(&mut exit.clone(), &journal, Environment::Production).is_err());
        let mut detached = exit.clone();
        detached.position_id = None;
        assert!(resolve(&mut detached, &journal, Environment::Sandbox).is_err());
        let empty = OrderJournal::create(&dir.path().join("empty.jsonl"), "account").unwrap();
        assert!(resolve(&mut exit.clone(), &empty, Environment::Sandbox).is_err());
        let mut wire = exit.clone();

        if partial && !restart && !defer {
            assert!(resolve(&mut wire, &journal, Environment::Sandbox).is_err());
            return;
        }

        assert!(
            resolve(&mut wire, &journal, Environment::Sandbox)
                .unwrap()
                .release_id
                .is_some()
        );
        let prepared =
            PreparedOrder::from_command("account", &wire, &verified, &terms, 11.into(), 10)
                .unwrap();
        assert_eq!(prepared.side(), OrderSide::Sell);
        let body = prepared.request_body().unwrap();
        assert_eq!(
            body["quantity"],
            if reduced || (partial && !complete) {
                "1"
            } else {
                "2"
            }
        );
        assert_eq!(body["confirmMarginTrade"], false);
        assert!(
            cache
                .borrow()
                .order(&exit.client_order_id)
                .unwrap()
                .is_reduce_only()
        );
    }

    #[rstest::rstest]
    #[case::live_cache(false, false, true, false)]
    #[case::serialized(false, true, true, true)]
    #[case::serialized_restart(true, true, true, true)]
    #[case::restored(true, false, true, false)]
    #[case::both_triggered(false, true, true, false)]
    #[case::one_way_link(false, false, false, false)]
    #[case::restored_one_way_link(true, false, false, false)]
    fn local_oco_admits_only_one_released_leg(
        #[case] restart: bool,
        #[case] both: bool,
        #[case] reciprocal: bool,
        #[case] serialize: bool,
    ) {
        use nautilus_common::messages::execution::SubmitOrderList;
        use nautilus_model::{
            identifiers::{OrderListId, VenueOrderId},
            orders::{OrderList, stubs::TestOrderEventStubs},
        };

        let (verified, terms) = fixture();
        let id = terms.instrument;
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let clock = observed_instrument_clock(&verified);
        let mut cache = moex_cache(&verified, client);
        let first = ClientOrderId::from("O-A");
        let second = ClientOrderId::from("O-B");
        let leg = |key, peer, price| {
            OrderTestBuilder::new(OrderType::StopLimit)
                .client_order_id(key)
                .instrument_id(id)
                .side(OrderSide::Buy)
                .quantity(Quantity::from(20))
                .price(Price::from("101.25"))
                .trigger_price(price)
                .time_in_force(TimeInForce::Day)
                .emulation_trigger(TriggerType::BidAsk)
                .order_list_id(OrderListId::from("OL-1"))
                .contingency_type(ContingencyType::Oco)
                .linked_order_ids(vec![peer])
                .build()
        };
        let orders = [
            leg(first, second, Price::from("100.00")),
            leg(
                second,
                if reciprocal {
                    first
                } else {
                    ClientOrderId::from("O-C")
                },
                Price::from("101.00"),
            ),
        ];
        let list = OrderList::from_orders(&orders, 0.into());
        let command = SubmitOrderList::new(
            orders[0].trader_id(),
            Some(client),
            orders[0].strategy_id(),
            list.clone(),
            orders.iter().map(|o| o.init_event().clone()).collect(),
            None,
            None,
            None,
            UUID4::new(),
            0.into(),
            None,
            None,
        );
        cache.borrow_mut().add_order_list(list).unwrap();

        for order in orders {
            cache
                .borrow_mut()
                .add_order(order, None, Some(client), false)
                .unwrap();
        }
        let policy = OrderEmulatorConfig::builder()
            .serialize_oco_releases(serialize)
            .build();
        let mut emulator = OrderEmulator::with_config(clock.clone(), cache.clone(), policy.clone());
        emulator.execute(TradingCommand::SubmitOrderList(command));

        if restart {
            emulator.on_dispose();
            let restored = moex_cache(&verified, client);

            for key in [first, second] {
                let held = cache.borrow().order_owned(&key).unwrap();
                let order = OrderAny::from_events(held.events_ref().to_vec()).unwrap();
                restored
                    .borrow_mut()
                    .add_order(order, None, Some(client), false)
                    .unwrap();
            }
            cache = restored;
            emulator = OrderEmulator::with_config(clock.clone(), cache.clone(), policy.clone());
            emulator.on_start().unwrap();
        }
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let risk = Rc::new(RefCell::new(RiskEngine::new(
            RiskEngineConfig::default(),
            portfolio,
            clock.clone(),
            cache.clone(),
        )));
        RiskEngine::register_msgbus_handlers(&risk);
        let tick = QuoteTick::new(
            id,
            Price::from("99.90"),
            Price::from(if both { "101.00" } else { "100.00" }),
            Quantity::from(50),
            Quantity::from(50),
            10.into(),
            10.into(),
        );
        cache.borrow_mut().add_quote(tick).unwrap();
        emulator.on_quote_tick(tick);
        let commands = execution.get_messages();
        assert_eq!(commands.len(), if both && !serialize { 2 } else { 1 });

        for cmd in commands {
            let TradingCommand::SubmitOrder(mut wire) = cmd else {
                panic!("expected a released order")
            };
            let mut cached = cache.borrow().order_owned(&wire.client_order_id).unwrap();
            let resolve = |cmd: &mut SubmitOrder, client, env| {
                resolve_local_release(cmd, &cached, &cache.borrow(), client, env)
            };
            assert!(resolve(&mut wire.clone(), client, Environment::Production).is_err());
            assert!(
                resolve(
                    &mut wire.clone(),
                    ClientId::from("OTHER"),
                    Environment::Sandbox
                )
                .is_err()
            );
            let mut altered = wire.clone();
            altered.order_init.linked_order_ids = None;
            assert!(resolve(&mut altered, client, Environment::Sandbox).is_err());
            let result = resolve(&mut wire, client, Environment::Sandbox);

            if (both && !serialize) || !reciprocal {
                assert!(result.is_err());
                continue;
            }
            let release = result.unwrap().unwrap();
            assert_eq!(wire.client_order_id, first);
            assert_eq!(cached.contingency_type(), Some(ContingencyType::Oco));
            let mut prepared =
                PreparedOrder::from_command("account", &wire, &verified, &terms, 11.into(), 10)
                    .unwrap();
            assert_eq!(prepared.request_body().unwrap()["quantity"], "2");
            let submitted = OrderEventAny::Submitted(prepared.submission_event(
                &wire,
                account,
                Some(release),
                12.into(),
            ));
            cache.borrow_mut().update_order(&submitted).unwrap();
            let accepted =
                TestOrderEventStubs::accepted(&cached, account, VenueOrderId::from("V-1"));
            cache.borrow_mut().update_order(&accepted).unwrap();
            emulator.on_quote_tick(tick);
            assert_eq!(execution.get_messages().len(), 1);
            cached = cache.borrow().order_owned(&first).unwrap();
            verify_active_oco(&cache.borrow(), &cached, client, &prepared).unwrap();
            let replayed = OrderAny::from_events(cached.events_ref().to_vec()).unwrap();
            verify_active_oco(&cache.borrow(), &replayed, client, &prepared).unwrap();
            assert!(verify_active_oco(&Cache::default(), &cached, client, &prepared).is_err());
            let mut wrong_list = cached.clone();
            wrong_list.set_order_list_id(OrderListId::from("OTHER"));
            assert!(verify_active_oco(&cache.borrow(), &wrong_list, client, &prepared).is_err());
            let mut changed = prepared.clone();
            changed.release_submission.as_mut().unwrap().causation_id = Some(UUID4::new());
            assert!(verify_active_oco(&cache.borrow(), &cached, client, &changed).is_err());
            changed.release_submission = None;
            assert!(verify_active_oco(&cache.borrow(), &cached, client, &changed).is_err());
            let instrument =
                crate::live_instruments::spot_instrument(&verified, Currency::from("RUB"), None)
                    .unwrap();
            let fill = TestOrderEventStubs::filled(
                &cached,
                &instrument,
                None,
                None,
                Some(Price::from("100.00")),
                Some(Quantity::from(10)),
                None,
                None,
                None,
                Some(account),
            );
            cache.borrow_mut().update_order(&fill).unwrap();

            if restart && serialize {
                // Restart before OrderManager receives the partial fill.
                emulator.on_dispose();
                emulator = OrderEmulator::with_config(clock.clone(), cache.clone(), policy.clone());
                emulator.on_start().unwrap();
            } else {
                emulator.on_event(&fill);
            }
            assert_eq!(
                cache.borrow().order(&first).unwrap().status(),
                OrderStatus::PartiallyFilled
            );
            let partial = cache.borrow().order_owned(&first).unwrap();
            verify_active_oco(&cache.borrow(), &partial, client, &prepared).unwrap();
            assert_eq!(
                cache.borrow().order(&second).unwrap().status(),
                OrderStatus::Canceled
            );
        }
    }

    #[rstest::rstest]
    #[case::accepted(BrokerOrderStatus::New, true, true)]
    #[case::partial(BrokerOrderStatus::Partial, true, true)]
    #[case::rejected(BrokerOrderStatus::Rejected, true, true)]
    #[case::no_event(BrokerOrderStatus::New, false, false)]
    #[case::different_release(BrokerOrderStatus::New, true, false)]
    fn recover_release_submission_from_reopened_journal(
        #[case] status: BrokerOrderStatus,
        #[case] persist_event: bool,
        #[case] matching: bool,
    ) {
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::events::OrderReleased;

        use crate::{
            execution_client::{TBankReconciliationClient, TBankReconciliationConfig},
            order_journal::OrderJournal,
        };

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("release.jsonl");
        let (verified, terms) = fixture();
        let mut intent = prepared();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let client = ClientId::from("TBANK");
        let cache = moex_cache(&verified, client);
        let id = intent.client_order_id();
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(intent.instrument())
            .client_order_id(id)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .time_in_force(TimeInForce::Day)
            .build();
        let release_id = UUID4::new();
        order
            .apply(OrderEventAny::Released(OrderReleased::new(
                order.trader_id(),
                order.strategy_id(),
                order.instrument_id(),
                id,
                Price::from("100.00"),
                release_id,
                10.into(),
                10.into(),
                None,
            )))
            .unwrap();
        let command = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            None,
            intent.request_id(),
            10.into(),
        );
        let cause = if matching { release_id } else { UUID4::new() };
        let submitted =
            intent.submission_event(&command, account, persist_event.then_some(cause), 12.into());
        cache
            .borrow_mut()
            .add_order(order, None, Some(client), false)
            .unwrap();
        let interrupted = crate::recovery::InterruptedReleases::capture(
            &cache.borrow(),
            client,
            submitted.trader_id,
            |_| true,
        );
        assert!(interrupted.require_clear(&cache.borrow(), account).is_err());
        let partial = status == BrokerOrderStatus::Partial;
        let observation = BrokerOrderObservation {
            request_id: intent.request_id(),
            venue_order_id: "venue".into(),
            status,
            lots_requested: 2,
            lots_executed: i64::from(partial),
            actual_commission: None,
            stages: if partial {
                vec![BrokerFillStage {
                    trade_id: "TRADE-1".into(),
                    lots: 1,
                    price: ExactMoney {
                        currency: Currency::RUB(),
                        amount_nanos: 100_250_000_000,
                    },
                    execution_at: 14.into(),
                }]
            } else {
                vec![]
            },
            observed_at: 15.into(),
            order_date: Some(13.into()),
        };
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(intent.clone()).unwrap();
        journal.observe(observation.clone()).unwrap();

        if persist_event && status == BrokerOrderStatus::New {
            // Validate the same released snapshot on a separate journal so the
            // original single-order recovery case remains independent.
            let mut chain =
                OrderJournal::create(&directory.path().join("chain.jsonl"), "account").unwrap();
            chain.admit_submit(intent.clone()).unwrap();
            chain.observe(observation.clone()).unwrap();
            let report = confirm_cash_replacement(
                &mut chain,
                account,
                &intent,
                &observation,
                &verified,
                &terms,
            );
            let mut released = cache.borrow().try_order_owned(&id).unwrap();
            let request = chain.request_for_client(id).unwrap();
            let result = crate::execution_client::project_replacement(
                &chain,
                request,
                &mut released,
                &report,
            );
            assert_eq!(result.is_ok(), matching);
            if matching {
                assert_eq!(released.venue_order_id(), Some(report.venue_order_id));
                assert_eq!(released.price(), report.price);
            }
        }
        drop(journal);

        let facts = crate::reports::execution_fill_facts(
            account,
            &intent,
            &observation,
            &observation.stages,
            &verified,
            None,
        )
        .unwrap();
        let config = TBankReconciliationConfig {
            broker_account: "account".to_owned(),
            token: "fixture".to_owned().into(),
            journal_path: path.clone(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![verified],
        };
        let original = std::fs::read(&path).unwrap();
        let adapter = TBankReconciliationClient::new(client, &config).unwrap();
        let mut engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache.clone(),
            None,
        );
        engine.register_client(Box::new(adapter)).unwrap();
        let report = crate::reports::order_report(account, &intent, &observation).unwrap();
        let mut altered = report.clone();
        altered.quantity = Quantity::from(10);
        assert!(
            engine
                .recover_retained_order_acceptance(client, &[altered], &[])
                .is_err()
        );
        assert_eq!(
            cache.borrow().order(&id).unwrap().status(),
            OrderStatus::Released
        );
        let reports = std::slice::from_ref(&report);

        if partial {
            assert!(
                engine
                    .recover_retained_order_acceptance(client, reports, &[])
                    .is_err()
            );
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Released
            );
        }
        let result = engine.recover_retained_order_acceptance(client, reports, &facts);

        if matching {
            result.unwrap();

            if status == BrokerOrderStatus::Rejected {
                assert_eq!(
                    cache.borrow().order(&id).unwrap().status(),
                    OrderStatus::Submitted
                );
                engine
                    .recover_retained_order_terminal(client, reports)
                    .unwrap();
            }
            engine
                .recover_retained_order_acceptance(client, reports, &facts)
                .unwrap();
            let recovered = cache.borrow().order_owned(&id).unwrap();
            // Acceptance recovery must not synthesize fills from cumulative quantity.
            assert_eq!(
                recovered.status(),
                if partial {
                    OrderStatus::Accepted
                } else {
                    report.order_status
                }
            );
            assert!(recovered.filled_qty().is_zero());
            assert_eq!(recovered.account_id(), Some(account));
            assert_eq!(
                recovered
                    .events_ref()
                    .iter()
                    .filter_map(|event| match event {
                        OrderEventAny::Submitted(s) => Some(*s),
                        _ => None,
                    })
                    .collect::<Vec<_>>(),
                vec![submitted]
            );
        } else {
            assert!(result.is_err());
            assert_eq!(
                cache.borrow().order(&id).unwrap().status(),
                OrderStatus::Released
            );
        }
        assert_eq!(
            interrupted.require_clear(&cache.borrow(), account).is_ok(),
            matching
        );
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[rstest::rstest]
    #[case::share(
        InstrumentFamily::Share,
        OrderInstruction::LimitDay,
        BrokerOrderStatus::New
    )]
    #[case::fund(
        InstrumentFamily::Fund,
        OrderInstruction::LimitDay,
        BrokerOrderStatus::Partial
    )]
    #[case::market(
        InstrumentFamily::Share,
        OrderInstruction::Market,
        BrokerOrderStatus::Rejected
    )]
    #[case::ioc(
        InstrumentFamily::Fund,
        OrderInstruction::LimitIoc,
        BrokerOrderStatus::Cancelled
    )]
    #[case::fok(
        InstrumentFamily::Share,
        OrderInstruction::LimitFok,
        BrokerOrderStatus::Cancelled
    )]
    fn recover_direct_cash_submission(
        #[case] family: InstrumentFamily,
        #[case] instruction: OrderInstruction,
        #[case] status: BrokerOrderStatus,
    ) {
        let (mut verified, terms) = fixture();
        verified.manifest.family = family;
        let (kind, tif) = instruction.native_type();
        let mut builder = OrderTestBuilder::new(kind);
        builder
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .time_in_force(tif);

        if kind == OrderType::Limit {
            builder.price(Price::from("100.25"));
        }
        check_cash_recovery(
            verified,
            terms,
            &[builder.build()],
            instruction,
            status,
            false,
        );
    }

    #[rstest::rstest]
    #[case::partial(BrokerOrderStatus::Partial)]
    #[case::rejected(BrokerOrderStatus::Rejected)]
    #[case::cancelled(BrokerOrderStatus::Cancelled)]
    #[case::accepted(BrokerOrderStatus::New)]
    fn recover_sandbox_bracket_entry(
        #[case] status: BrokerOrderStatus,
        #[values(OrderInstruction::Market, OrderInstruction::LimitDay)]
        instruction: OrderInstruction,
    ) {
        let (verified, terms) = fixture();
        let limit = (instruction == OrderInstruction::LimitDay).then(|| Price::from("100.25"));
        let orders = cash_bracket(
            terms.instrument,
            Rc::new(RefCell::new(VirtualClock::new())),
            limit,
        );
        check_cash_recovery(verified, terms, &orders, instruction, status, false);
    }

    #[rstest::rstest]
    fn submitted_bracket_rechecks_original_exit_instructions(#[values(1, 2)] leg: usize) {
        use nautilus_model::orders::stubs::TestOrderEventStubs;

        let (_, terms) = fixture();
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let orders = cash_bracket(
            terms.instrument,
            Rc::new(RefCell::new(VirtualClock::new())),
            None,
        );
        let mut parent = orders[0].clone();
        let submitted = TestOrderEventStubs::submitted(&parent, account);
        parent.apply(submitted.clone()).unwrap();
        let OrderEventAny::Submitted(event) = submitted else {
            unreachable!()
        };
        let entry = BracketSubmission {
            list: parent.order_list_id().unwrap(),
            exits: [1, 2].map(|i| BracketExit::from_order(&orders[i]).unwrap()),
            event,
        };
        let original = orders[leg].init_event();
        let verify = |init| {
            let mut cache = Cache::default();
            let exit = OrderAny::try_from(init).unwrap();
            assert_eq!(
                BracketExit::from_order(&exit).unwrap(),
                entry.exits[leg - 1]
            );

            for child in [exit, orders[3 - leg].clone()] {
                cache.add_order(child, None, Some(client), false).unwrap();
            }
            crate::bracket::verify_bracket_entry(&entry, &parent, &cache, client, account)
        };
        verify(original.clone()).unwrap();
        let mut invalid = original.clone();
        invalid.reduce_only = false;
        assert!(verify(invalid).is_err());
        let mut invalid = original.clone();
        invalid.linked_order_ids = Some(vec![parent.client_order_id()]);
        assert!(verify(invalid).is_err());
        let mut invalid = original.clone();
        invalid.trigger_instrument_id = Some(InstrumentId::from("OTHER.MOEX"));
        assert!(verify(invalid).is_err());
        let mut invalid = original.clone();
        invalid.order_side = OrderSide::Buy;
        assert!(verify(invalid).is_err());
        let mut invalid = original.clone();
        invalid.quantity = Quantity::from(10);
        assert!(verify(invalid).is_err());
    }

    #[rstest::rstest]
    fn recover_replaced_limit_without_original_acceptance(#[values(false, true)] bracket: bool) {
        let (verified, terms) = fixture();
        let limit = Price::from("100.25");
        let orders = if bracket {
            cash_bracket(
                terms.instrument,
                Rc::new(RefCell::new(VirtualClock::new())),
                Some(limit),
            )
        } else {
            vec![
                OrderTestBuilder::new(OrderType::Limit)
                    .instrument_id(terms.instrument)
                    .side(OrderSide::Buy)
                    .quantity(Quantity::from(20))
                    .price(limit)
                    .time_in_force(TimeInForce::Day)
                    .build(),
            ]
        };
        check_cash_recovery(
            verified,
            terms,
            &orders,
            OrderInstruction::LimitDay,
            BrokerOrderStatus::New,
            true,
        );
    }

    fn confirm_cash_replacement(
        journal: &mut crate::order_journal::OrderJournal,
        account: AccountId,
        intent: &PreparedOrder,
        observation: &BrokerOrderObservation,
        verified: &VerifiedInstrument,
        terms: &DatedTerms,
    ) -> OrderStatusReport {
        let revised = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            intent.client_order_id(),
            verified,
            terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::from(100)),
            16.into(),
            10,
        )
        .unwrap();
        journal
            .admit_replace(intent.request_id(), revised.clone())
            .unwrap();
        let mut old = observation.clone();
        old.status = BrokerOrderStatus::Cancelled;
        old.observed_at = 17.into();
        journal.observe(old).unwrap();
        let next = BrokerOrderObservation {
            request_id: revised.request_id(),
            venue_order_id: "replacement".into(),
            observed_at: 19.into(),
            order_date: Some(18.into()),
            ..observation.clone()
        };
        let report = crate::reports::order_report(account, &revised, &next).unwrap();
        journal.observe(next).unwrap();
        journal.confirm_replace(revised.request_id()).unwrap();
        report
    }

    #[derive(Clone, Copy)]
    enum Delivery {
        PrivateFirst,
        RestFirst,
        LateFee,
    }

    #[rstest::rstest]
    #[case::cancelled_ioc(TimeInForce::Ioc, false)]
    #[case::cancelled_day(TimeInForce::Day, false)]
    #[case::filled_day(TimeInForce::Day, true)]
    #[case::filled_ioc(TimeInForce::Ioc, true)]
    #[case::filled_fok(TimeInForce::Fok, true)]
    fn terminal_limit_recovers_only_executed_lots(
        #[case] tif: TimeInForce,
        #[case] filled: bool,
        #[values(false, true)] production: bool,
        #[values(false, true)] conditional: bool,
        #[values(Delivery::PrivateFirst, Delivery::RestFirst, Delivery::LateFee)]
        delivery: Delivery,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::events::OrderReleased;

        use crate::{
            execution_client::{TBankReconciliationClient, TBankReconciliationConfig},
            private_stream::{PrivateOrderState, PrivateTrade},
            recovery::tests::{working_account, working_journal},
            reports::{AllocatedTradeCost, MatchedCosts, fill_reports, order_report},
        };

        let private_first = matches!(delivery, Delivery::PrivateFirst);
        let late_fee = matches!(delivery, Delivery::LateFee);
        let (verified, terms) = fixture();
        let client = ClientId::from("TBANK");
        let account = working_account(production);
        let native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(side)
            .quantity(Quantity::from(30))
            .price(Price::from("100.25"))
            .time_in_force(tif)
            .build();
        let cmd = SubmitOrder::from_order(
            &native,
            native.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            10.into(),
        );
        let mut order =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 11.into(), 10).unwrap();
        let (native, release_id) = if conditional {
            let trigger = OrderTestBuilder::new(OrderType::StopLimit)
                .client_order_id(native.client_order_id())
                .instrument_id(terms.instrument)
                .side(side)
                .quantity(Quantity::from(30))
                .price(Price::from("100.25"))
                .trigger_price(Price::from("100.25"))
                .emulation_trigger(TriggerType::BidAsk)
                .time_in_force(tif)
                .build();
            let mut leg = native.init_event().clone();
            leg.trigger_instrument_id = Some(terms.instrument);
            let release = OrderReleased::new(
                native.trader_id(),
                native.strategy_id(),
                terms.instrument,
                native.client_order_id(),
                Price::from("100.25"),
                UUID4::new(),
                10.into(),
                10.into(),
                None,
            );
            let events = vec![
                OrderEventAny::Initialized(trigger.init_event().clone()),
                OrderEventAny::Initialized(leg),
                OrderEventAny::Released(release),
            ];
            (
                OrderAny::from_events(events).unwrap(),
                Some(release.event_id),
            )
        } else {
            (native, None)
        };
        let submitted = order.initial_submission_event(&cmd, account, release_id, 12.into());
        let request = order.request_id();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("limit.jsonl");
        let mut journal = working_journal(&path, production);
        journal.admit_submit(order.clone()).unwrap();
        let cash = |amount_nanos| ExactMoney {
            currency: Currency::RUB(),
            amount_nanos,
        };
        let trade_count = if filled { 3 } else { 2 };
        let status = if filled {
            BrokerOrderStatus::Filled
        } else {
            BrokerOrderStatus::Cancelled
        };
        let expected = if filled {
            OrderStatus::Filled
        } else {
            OrderStatus::Canceled
        };
        let quantity = if filled { 30 } else { 20 };
        let stages: Vec<_> = [14_u64, 15, 16]
            .into_iter()
            .take(trade_count)
            .map(|at| BrokerFillStage {
                trade_id: format!("trade-{at}"),
                lots: 1,
                price: cash(100_250_000_000),
                execution_at: at.into(),
            })
            .collect();
        let obs = BrokerOrderObservation {
            request_id: request,
            venue_order_id: "venue".into(),
            status,
            lots_requested: 3,
            lots_executed: trade_count as i64,
            actual_commission: Some(cash(250_000_000 * trade_count as i128)),
            stages: stages.clone(),
            observed_at: 17.into(),
            order_date: Some(13.into()),
        };
        let costs = MatchedCosts {
            operation_id: "venue".into(),
            bond_cash: None,
            costs: stages
                .iter()
                .map(|stage| AllocatedTradeCost {
                    stage: stage.clone(),
                    commission: cash(250_000_000),
                })
                .collect(),
        };
        let ack = PrivateOrderState {
            session: UUID4::new(),
            ordinal: 1,
            stream_id: "orders".into(),
            account: "account".into(),
            venue_order_id: "venue".into(),
            request_id: Some(request.to_string()),
            instrument_uid: order.uid().into(),
            side,
            status: BrokerOrderStatus::New,
            order_type: 1,
            time_in_force: match tif {
                TimeInForce::Day => 1,
                TimeInForce::Ioc => 2,
                TimeInForce::Fok => 3,
                _ => unreachable!(),
            },
            lot_size: 10,
            requested: 3,
            executed: 0,
            left: 3,
            cancelled: 0,
            created_at: Some(13.into()),
            completion_at: None,
            received_at: 16.into(),
            trades: vec![],
            provisional: false,
        };
        let trades: Vec<_> = stages
            .iter()
            .map(|stage| PrivateTrade {
                trade_id: stage.trade_id.clone(),
                quantity: 10,
                quote_nanos: stage.price.amount_nanos,
                execution_at: stage.execution_at,
            })
            .collect();
        let partial = PrivateOrderState {
            ordinal: 3,
            status: BrokerOrderStatus::Partial,
            executed: 2,
            left: 1,
            received_at: if private_first { 16 } else { 18 }.into(),
            trades: trades[..2].to_vec(),
            ..ack.clone()
        };

        if private_first {
            journal.observe_private_state(ack.clone()).unwrap();
            journal.observe_private_state(partial.clone()).unwrap();
            let mut lost = obs.clone();
            lost.lots_executed = 1;
            lost.stages.truncate(1);
            lost.status = BrokerOrderStatus::Cancelled;
            assert!(journal.observe(lost).is_err());
            assert!(journal.latest(request).is_none());
        }

        if late_fee {
            let mut pending = obs.clone();
            pending.actual_commission = if production { Some(cash(0)) } else { None };
            journal.observe(pending).unwrap();
            // Production can already recognize NEW from the complete fill alone.
            let late = if side == OrderSide::Buy && !(production && filled) {
                PrivateOrderState {
                    received_at: 18.into(),
                    ..ack.clone()
                }
            } else {
                partial.clone()
            };
            assert!(journal.observe_private_state(late.clone()).is_err());
            assert!(journal.require_consistent_executions().is_err());
            drop(journal);
            journal = OrderJournal::reopen_scoped(
                &path,
                "account",
                production.then_some(terms.instrument),
            )
            .unwrap();
            let review = journal.pending_limit_cost_review().unwrap().unwrap();
            assert!(review.retained_costs.is_none());
            assert_eq!(review.retained_stages, stages);
            let mut first = obs;
            first.observed_at = 19.into();
            let mut second = first.clone();
            second.observed_at = 20.into();
            let mut stale = first.clone();
            stale.observed_at = 18.into();
            let mut wrong_stage = second.clone();
            wrong_stage.stages[0].price.amount_nanos += 1;
            let mut wrong_fee = second.clone();
            wrong_fee.actual_commission = Some(cash(500_000_001));

            for pair in [
                [stale, second.clone()],
                [first.clone(), first.clone()],
                [first.clone(), wrong_stage],
                [first.clone(), wrong_fee],
            ] {
                assert!(
                    journal
                        .retain_rechecked_limit_costs(pair, costs.clone())
                        .is_err()
                );
                assert!(journal.require_consistent_executions().is_err());
                assert!(journal.matched_costs(request).is_none());
            }

            let mut other = costs.clone();
            other.operation_id = "another-order".into();
            assert!(
                journal
                    .retain_rechecked_limit_costs([first.clone(), second.clone()], other)
                    .is_err()
            );

            if production {
                let mut missing = first.clone();
                missing.stages.clear();
                assert!(
                    journal
                        .retain_rechecked_limit_costs([missing, second.clone()], costs.clone())
                        .is_err()
                );
            } else {
                first.stages.clear();
                second.stages.clear();
            }
            let progress = journal.order_progress();
            journal
                .retain_rechecked_limit_costs([first, second], costs)
                .unwrap();
            assert!(journal.order_progress() > progress);
            assert!(journal.require_consistent_executions().is_ok());
            assert!(journal.observe_private_state(late).is_err());
        } else {
            journal.observe(obs).unwrap();
            if !(private_first || production && filled) {
                assert!(journal.observe_private_state(ack.clone()).is_err());
            }
            journal.retain_costs(request, costs).unwrap();
        }

        if matches!(delivery, Delivery::RestFirst) {
            journal.observe_private_state(ack).unwrap();
            let mut bad = partial.clone();
            bad.received_at = 16.into();
            bad.trades[0].quote_nanos += 1;
            assert!(journal.observe_private_state(bad).is_err());
            let mut foreign = partial.clone();
            foreign.received_at = 16.into();
            foreign.trades[0].trade_id = "foreign".into();
            assert!(journal.observe_private_state(foreign).is_err());
            let mut sparse = partial.clone();
            sparse.received_at = 16.into();
            sparse.trades.pop();
            assert!(journal.observe_private_state(sparse).is_err());
            let mut first = partial.clone();
            first.ordinal = 2;
            first.received_at = 16.into();
            first.executed = 1;
            first.left = 2;
            first.trades.truncate(1);
            let mut skipped = first.clone();
            skipped.trades[0] = partial.trades[1].clone();
            assert!(journal.observe_private_state(skipped).is_err());
            journal.observe_private_state(first).unwrap();
            journal.observe_private_state(partial.clone()).unwrap();
            assert!(journal.private_state("venue").is_none());
        }
        let terminal = PrivateOrderState {
            ordinal: 4,
            status,
            left: 0,
            executed: trade_count as i64,
            cancelled: i64::from(!filled),
            trades,
            ..partial
        };
        journal.observe_private_state(terminal).unwrap();
        drop(journal);

        let journal =
            OrderJournal::reopen_scoped(&path, "account", production.then_some(terms.instrument))
                .unwrap();
        journal.verify_private_inventory().unwrap();
        let latest = journal.latest(request).unwrap();
        let report = order_report(account, &order, latest).unwrap();
        assert_eq!(report.order_status, expected);
        assert_eq!(report.filled_qty, Quantity::from(quantity));
        let facts = journal
            .spot_execution_facts(account, request, &verified)
            .unwrap();
        let fills = fill_reports(
            account,
            &order,
            latest,
            journal.matched_costs(request).unwrap(),
        )
        .unwrap();
        assert_eq!(fills.len(), trade_count);
        assert!(
            fills.iter().all(
                |f| f.last_qty == Quantity::from(10) && f.commission == Money::from("0.25 RUB")
            )
        );

        if conditional {
            let cache = cash_cache(&verified, client, account);
            cache
                .borrow_mut()
                .add_order(native.clone(), None, Some(client), false)
                .unwrap();
            let verify = |candidate: &OrderAny| {
                crate::recovery::verify_retained_cash_submission(
                    &journal,
                    request,
                    candidate,
                    &cache.borrow(),
                    native.trader_id(),
                    client,
                    account,
                )
            };
            let mut repriced = native.events_ref().to_vec();
            for event in &mut repriced {
                if let OrderEventAny::Initialized(init) = event {
                    init.price = Some(Price::from("100.50"));
                }
            }
            assert!(verify(&OrderAny::from_events(repriced).unwrap()).is_err());
            verify(&native).unwrap();
            let mut wrong = native.clone();
            let mut foreign = submitted;
            foreign.causation_id = Some(UUID4::new());
            wrong.apply(OrderEventAny::Submitted(foreign)).unwrap();
            assert!(verify(&wrong).is_err());
            let mut other = native.clone();
            foreign = submitted;
            foreign.event_id = UUID4::new();
            other.apply(OrderEventAny::Submitted(foreign)).unwrap();
            assert!(verify(&other).is_err());
            let mut accepted = native.clone();
            accepted.apply(OrderEventAny::Submitted(submitted)).unwrap();
            verify(&accepted).unwrap();
        }
        drop(journal);

        if !production && side == OrderSide::Buy {
            let cache = moex_cache(&verified, client);
            let id = native.client_order_id();
            cache
                .borrow_mut()
                .add_order(native, None, Some(client), false)
                .unwrap();
            let config = TBankReconciliationConfig {
                broker_account: "account".to_owned(),
                token: "fixture".to_owned().into(),
                journal_path: path,
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![verified],
            };
            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            let mut engine = ExecutionEngine::new(clock.clone(), cache.clone(), None);
            engine
                .register_client(Box::new(
                    TBankReconciliationClient::new(client, &config).unwrap(),
                ))
                .unwrap();
            let reports = std::slice::from_ref(&report);

            for _ in 0..2 {
                engine
                    .recover_retained_order_acceptance(client, reports, &facts)
                    .unwrap();
                engine
                    .recover_retained_execution_source(client, facts.clone())
                    .unwrap();
                engine
                    .recover_retained_order_terminal(client, reports)
                    .unwrap();
                let mut portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
                portfolio.initialize_positions();
                assert_eq!(
                    portfolio.net_position(&terms.instrument),
                    Decimal::from(quantity)
                );
                let cache = cache.borrow();
                let recovered = cache.order(&id).unwrap();
                assert_eq!(recovered.status(), expected);
                assert_eq!(
                    recovered
                        .events_ref()
                        .iter()
                        .filter(|e| matches!(e, OrderEventAny::Submitted(_)))
                        .count(),
                    1
                );
                assert!(
                    recovered
                        .events_ref()
                        .contains(&OrderEventAny::Submitted(submitted))
                );
                crate::recovery::verify_cash_submission(
                    &order,
                    &recovered,
                    &cache,
                    submitted.trader_id,
                    client,
                    account,
                )
                .unwrap();
                assert_eq!(recovered.filled_qty(), Quantity::from(quantity));
                let position = cache.position_for_order(&id).unwrap();
                assert_eq!(position.trade_ids().len(), trade_count);
                assert_eq!(
                    position.commissions(),
                    vec![Money::from(if filled { "0.75 RUB" } else { "0.50 RUB" })]
                );
            }
        }
    }

    fn check_cash_recovery(
        verified: VerifiedInstrument,
        terms: DatedTerms,
        orders: &[OrderAny],
        instruction: OrderInstruction,
        status: BrokerOrderStatus,
        replace: bool,
    ) {
        use nautilus_common::{cache::CacheView, factories::ExecutionClientFactory};
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::orders::OrderList;

        use crate::execution_client::{
            TBankReconciliationClient, TBankReconciliationConfig, TBankSandboxExecutionConfig,
            TBankSandboxExecutionFactory,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cash.jsonl");
        let account = AccountId::from("TBANK_SANDBOX-account");
        let client = ClientId::from("TBANK");
        let cache = moex_cache(&verified, client);
        let order = orders[0].clone();
        let id = order.client_order_id();
        if order.order_list_id().is_some() {
            cache
                .borrow_mut()
                .add_order_list(OrderList::from_orders(orders, 0.into()))
                .unwrap();
        }

        for leg in orders {
            cache
                .borrow_mut()
                .add_order(leg.clone(), None, Some(client), false)
                .unwrap();
        }
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let mut command = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            10.into(),
        );
        let admit = |cmd: &mut SubmitOrder| {
            crate::bracket::resolve_cash_order(
                cmd,
                &order,
                &cache.borrow(),
                client,
                account,
                Environment::Sandbox,
                &journal,
            )
        };
        let mut stale = command.clone();
        stale.order_init.event_id = UUID4::new();
        assert!(admit(&mut stale).is_err());
        let admission = admit(&mut command).unwrap();
        let mut intent =
            PreparedOrder::from_command("account", &command, &verified, &terms, 11.into(), 10)
                .unwrap();
        assert_eq!(intent.instruction(), instruction);
        let submitted = admission.submission_event(&mut intent, &command, account, 12.into());
        assert_eq!(submitted.causation_id, Some(order.init_id()));
        journal.admit_submit(intent.clone()).unwrap();
        let partial = status == BrokerOrderStatus::Partial;
        let observation = BrokerOrderObservation {
            request_id: intent.request_id(),
            venue_order_id: "direct".into(),
            status,
            lots_requested: 2,
            lots_executed: i64::from(partial),
            actual_commission: None,
            stages: if partial {
                vec![BrokerFillStage {
                    trade_id: "one".into(),
                    lots: 1,
                    price: ExactMoney {
                        currency: Currency::RUB(),
                        amount_nanos: 100_250_000_000,
                    },
                    execution_at: 14.into(),
                }]
            } else {
                vec![]
            },
            observed_at: 15.into(),
            order_date: Some(13.into()),
        };
        let mut report = crate::reports::order_report(account, &intent, &observation).unwrap();
        assert!(crate::recovery::retained_submission(&journal, &order, &report).is_err());
        journal.observe(observation.clone()).unwrap();

        if replace {
            report = confirm_cash_replacement(
                &mut journal,
                account,
                &intent,
                &observation,
                &verified,
                &terms,
            );
        }
        drop(journal);

        let facts = crate::reports::execution_fill_facts(
            account,
            &intent,
            &observation,
            &observation.stages,
            &verified,
            None,
        )
        .unwrap();
        let config = TBankReconciliationConfig {
            broker_account: "account".to_owned(),
            token: "fixture".to_owned().into(),
            journal_path: path.clone(),
            timeout_secs: 1,
            max_operation_pages: 1,
            instruments: vec![verified],
        };
        let original = std::fs::read(&path).unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        let mut engine = ExecutionEngine::new(clock.clone(), cache.clone(), None);

        if order.order_list_id().is_some() || replace {
            let config = TBankSandboxExecutionConfig {
                reconciliation: config,
                terms: vec![terms],
                max_age_ns: 10,
            };
            let adapter = TBankSandboxExecutionFactory
                .create(
                    order.trader_id(),
                    "TBANK",
                    &config,
                    CacheView::new(cache.clone()),
                    clock,
                )
                .unwrap();
            engine.register_client(adapter).unwrap();
        } else {
            let adapter = TBankReconciliationClient::new(client, &config).unwrap();
            engine.register_client(Box::new(adapter)).unwrap();
        }
        let mut altered = report.clone();
        altered.reduce_only = true;
        assert!(
            engine
                .recover_retained_order_acceptance(client, &[altered], &facts)
                .is_err()
        );
        assert_eq!(cache.borrow().order(&id).unwrap().events_ref().len(), 1);
        let reports = std::slice::from_ref(&report);

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, reports, &facts)
                .unwrap();
            engine
                .recover_retained_execution_source(client, facts.clone())
                .unwrap();
            engine
                .recover_retained_order_terminal(client, reports)
                .unwrap();
            let cache = cache.borrow();
            let recovered = cache.order(&id).unwrap();
            assert_eq!(
                recovered.events_ref()[1],
                OrderEventAny::Submitted(submitted)
            );

            if replace {
                assert_eq!(recovered.events_ref().len(), 4);
                assert!(
                    matches!(&recovered.events_ref()[2], OrderEventAny::Accepted(first) if first.venue_order_id.as_str() == "direct")
                );
                assert_eq!(recovered.price(), report.price);
                assert_eq!(recovered.venue_order_id(), Some(report.venue_order_id));
            }
            assert_eq!(recovered.status(), report.order_status);
            assert_eq!(recovered.filled_qty(), report.filled_qty);
            assert_eq!(recovered.trade_ids().len(), facts.len());

            for child in &orders[1..] {
                assert!(
                    cache
                        .order(&child.client_order_id())
                        .unwrap()
                        .venue_order_id()
                        .is_none()
                );
            }
            crate::recovery::verify_cash_submission(
                &intent,
                &recovered,
                &cache,
                order.trader_id(),
                client,
                account,
            )
            .unwrap();
            assert!(
                crate::recovery::verify_cash_submission(
                    &intent,
                    &recovered,
                    &cache,
                    order.trader_id(),
                    ClientId::from("OTHER"),
                    account
                )
                .is_err()
            );
        }

        if order.order_list_id().is_some() {
            let config = OrderEmulatorConfig::builder()
                .serialize_oco_releases(true)
                .require_closed_oto_parent(true)
                .build();

            for _ in 0..2 {
                let mut emulator = OrderEmulator::with_config(
                    Rc::new(RefCell::new(VirtualClock::new())),
                    cache.clone(),
                    config.clone(),
                );
                emulator.on_start().unwrap();

                for child in &orders[1..] {
                    let child = cache
                        .borrow()
                        .order_owned(&child.client_order_id())
                        .unwrap();
                    assert!(child.venue_order_id().is_none());

                    match status {
                        BrokerOrderStatus::Rejected | BrokerOrderStatus::Cancelled => {
                            assert_eq!(child.status(), OrderStatus::Canceled);
                            assert_eq!(child.events_ref().len(), 2);
                        }
                        BrokerOrderStatus::New => {
                            assert_eq!(child.status(), OrderStatus::Initialized);
                        }
                        BrokerOrderStatus::Partial => {
                            assert!(child.is_emulated());
                            assert_eq!(child.quantity(), report.filled_qty);
                        }
                        _ => unreachable!(),
                    }
                }
                emulator.on_dispose();
            }
        }
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }

    #[rstest::rstest]
    #[case::buy(OrderSide::Buy, "100.30", "100.31", "100.32")]
    #[case::sell(OrderSide::Sell, "100.20", "100.18", "100.19")]
    fn passive_cash_replacement_requires_fresh_same_side_book(
        #[case] side: OrderSide,
        #[case] price: &str,
        #[case] bid: &str,
        #[case] ask: &str,
    ) {
        let mut original = prepared();
        original.side = side;
        let mut revised = original.clone();
        revised.request_id = UUID4::new();
        let limit = Price::from(price).as_decimal();
        revised.native_price = Some(limit);
        revised.price_nanos = Some(ratio(limit, Decimal::ONE, 9).unwrap());
        assert!(revised.validate_replacement(&original).is_err());
        let quote = QuoteTick::new_checked(
            original.instrument,
            Price::from(bid),
            Price::from(ask),
            Quantity::from(10),
            Quantity::from(10),
            12.into(),
            13.into(),
        )
        .unwrap();
        revised.retain_reprice_book(
            original.request_id,
            &[original.request_id],
            Environment::Sandbox.account_id("account").unwrap(),
            quote,
            14.into(),
            2,
        );
        revised.validate_replacement(&original).unwrap();
        let raw = serde_json::to_vec(&revised).unwrap();
        let decoded: PreparedOrder = serde_json::from_slice(&raw).unwrap();
        assert_eq!(decoded, revised);
        decoded.validate_replacement(&original).unwrap();
        let mut smaller = revised.clone();
        smaller.lots -= 1;
        let body = smaller.replace_body(&original, "venue").unwrap();
        assert_eq!(body["quantity"], "1");
        assert_eq!(body["confirmMarginTrade"], false);
        let mut legacy = smaller.clone();
        legacy.reprice_book.as_mut().unwrap().account_id = None;
        assert!(legacy.validate_replacement(&original).is_err());
        let mut unknown = original.clone();
        unknown.family = None;
        assert!(smaller.validate_replacement(&unknown).is_err());
        let mut stale = smaller;
        stale.reprice_book.as_mut().unwrap().checked_at = 15.into();
        assert!(stale.validate_replacement(&original).is_err());
        let mut larger = revised.clone();
        larger.lots += 1;
        assert!(larger.validate_replacement(&original).is_err());

        for invalidate in [
            (|b: &mut RepriceBook| b.checked_at = 15.into()) as fn(&mut RepriceBook),
            |b| b.checked_at = 12.into(),
            |b| b.quote.ts_event = 14.into(),
            |b| b.target = UUID4::new(),
            |b| b.quote.instrument_id = InstrumentId::from("OTHER.MOEX"),
            |b| b.quote.bid_price = b.quote.ask_price,
            |b| {
                b.quote.bid_price = Price::from("100.23");
                b.quote.ask_price = Price::from("100.27");
            },
        ] {
            let mut changed = revised.clone();
            invalidate(changed.reprice_book.as_mut().unwrap());
            assert!(changed.validate_replacement(&original).is_err());
        }
    }

    #[rstest::rstest]
    fn passive_replacement_journal_checks_submission_and_replays_lost_reply(
        #[values(false, true)] direct: bool,
        #[values(1, 2)] lots: i64,
        #[values(false, true)] production: bool,
    ) {
        use crate::{
            order_journal::OrderJournal,
            recovery::tests::{working_account, working_journal},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("passive.jsonl");
        let mut journal = working_journal(&path, production);
        let account = working_account(production);
        let mut original = prepared();
        let mut revised = original.clone();
        revised.request_id = UUID4::new();
        revised.lots = lots;
        revised.native_price = Some(Decimal::from(101));
        revised.price_nanos = Some(101_000_000_000);
        revised.prepared_at = 15.into();
        let quote = QuoteTick::new_checked(
            original.instrument,
            Price::from("101.00"),
            Price::from("101.01"),
            Quantity::from(10),
            Quantity::from(10),
            16.into(),
            17.into(),
        )
        .unwrap();
        let target = original.request_id;
        revised.retain_reprice_book(target, &[target], account, quote, 18.into(), 2);
        assert!(journal.admit_submit(revised.clone()).is_err());

        if direct {
            let event = OrderSubmitted::new(
                "TESTER-001".into(),
                "S-001".into(),
                original.instrument,
                original.client_order_id,
                account,
                UUID4::new(),
                12.into(),
                12.into(),
                Some(UUID4::new()),
            );
            original.direct_submission = Some(Box::new(event));
        }
        journal.admit_submit(original).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: target,
                venue_order_id: "prior".into(),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 14.into(),
                order_date: Some(13.into()),
            })
            .unwrap();
        let mut wrong = revised.clone();
        wrong.reprice_book.as_mut().unwrap().account_id = Some(working_account(!production));
        assert!(journal.admit_replace(target, wrong).is_err());
        let mut legacy = revised.clone();
        legacy.reprice_book.as_mut().unwrap().account_id = None;

        if production {
            assert!(journal.admit_replace(target, legacy).is_err());
        } else {
            legacy.verify_reprice_account(account).unwrap();
        }
        let result = journal.admit_replace(target, revised.clone());

        if !direct {
            assert!(result.is_err());
            assert!(journal.unconfirmed_replacement().is_none());
            return;
        }
        result.unwrap();
        drop(journal);
        let reopened =
            OrderJournal::reopen_scoped(&path, "account", production.then_some(revised.instrument))
                .unwrap();
        assert_eq!(reopened.unconfirmed_replacement(), Some(revised.request_id));
        assert_eq!(reopened.order(revised.request_id), Some(&revised));
        drop(reopened);
        let contents = std::fs::read_to_string(&path).unwrap();
        let stale = contents.replace(r#""max_age_ns":2"#, r#""max_age_ns":1"#);
        assert_ne!(contents, stale);
        std::fs::write(&path, stale).unwrap();
        assert!(
            OrderJournal::reopen_scoped(&path, "account", production.then_some(revised.instrument))
                .is_err()
        );
    }

    #[rstest::rstest]
    fn retained_family_survives_replacement_and_legacy_replay(
        #[values(
            InstrumentFamily::Share,
            InstrumentFamily::Fund,
            InstrumentFamily::Option
        )]
        family: InstrumentFamily,
    ) {
        let original = prepared_for(family);
        let mut row = serde_json::to_value(&original).unwrap();
        let restored: PreparedOrder = serde_json::from_value(row.clone()).unwrap();
        assert_eq!(restored.family(), Some(family));
        assert_eq!(
            original.request_body().unwrap(),
            restored.request_body().unwrap()
        );
        assert!(original.request_body().unwrap().get("family").is_none());
        let next = prepared_for(family);
        next.validate_replacement_scope(&restored).unwrap();
        assert!(original.request_body().unwrap().get("listing").is_none());
        let mut changed = next.clone();
        changed.listing.as_mut().unwrap().position_uid.push('2');
        assert!(changed.validate_replacement_scope(&restored).is_err());
        let mut changed = next.clone();
        changed.listing.as_mut().unwrap().increment = Decimal::new(5, 2);
        changed.validate().unwrap();
        assert!(changed.validate_replacement_scope(&restored).is_err());
        row.as_object_mut().unwrap().remove("listing");
        let prior: PreparedOrder = serde_json::from_value(row.clone()).unwrap();
        assert_eq!(serde_json::to_value(&prior).unwrap(), row);
        next.validate_replacement_scope(&prior).unwrap();
        assert!(prior.validate_replacement_scope(&next).is_err());
        let other = if family == InstrumentFamily::Option {
            InstrumentFamily::Share
        } else {
            InstrumentFamily::Option
        };
        assert!(
            prepared_for(other)
                .validate_replacement_scope(&restored)
                .is_err()
        );
        row["family"] = json!("future");
        let wrong: PreparedOrder = serde_json::from_value(row.clone()).unwrap();
        assert!(wrong.validate().is_err());
        row.as_object_mut().unwrap().remove("family");
        let legacy: PreparedOrder = serde_json::from_value(row.clone()).unwrap();
        legacy.validate().unwrap();
        assert!(legacy.family().is_none());
        assert_eq!(serde_json::to_value(&legacy).unwrap(), row);
        assert!(legacy.validate_replacement_scope(&next).is_err());
        next.validate_replacement_scope(&legacy).unwrap();
    }

    #[rstest::rstest]
    fn option_admission_cannot_be_replayed_as_cash(
        #[values(TimeInForce::Day, TimeInForce::Ioc)] tif: TimeInForce,
        #[values(
            InstrumentFamily::Fund,
            InstrumentFamily::Share,
            InstrumentFamily::Option
        )]
        admitted: InstrumentFamily,
    ) {
        let (mut verified, terms) = fixture();
        verified.manifest.family = InstrumentFamily::Option;
        let client = ClientId::from("TBANK");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .side(OrderSide::Buy)
            .time_in_force(tif)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .build();
        let cmd = SubmitOrder::from_order(
            &order,
            order.trader_id(),
            Some(client),
            None,
            UUID4::new(),
            11.into(),
        );
        let mut cache = Cache::default();
        cache.add_order(order, None, Some(client), true).unwrap();
        let mut intent =
            PreparedOrder::from_command("account", &cmd, &verified, &terms, 11.into(), 5).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("option.jsonl");
        let journal = OrderJournal::create(&path, "account").unwrap();
        let mut original = verified;
        original.manifest.family = admitted;
        journal
            .retain_admission(&cache, client, &cmd, &original)
            .unwrap();
        drop(journal);
        let bytes = std::fs::read(&path).unwrap();
        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        intent.initial_submission_event(
            &cmd,
            Environment::Sandbox.account_id("account").unwrap(),
            None,
            12.into(),
        );
        assert!(!intent.is_cash_limit_submission());
        let result = journal.admit_submit(intent.clone());
        if admitted == InstrumentFamily::Option {
            result.unwrap();
            drop(journal);
            let restored = OrderJournal::reopen(&path, "account").unwrap();
            assert_eq!(
                restored.order(cmd.command_id).unwrap().family(),
                Some(admitted)
            );
        } else {
            assert!(
                result
                    .unwrap_err()
                    .to_string()
                    .contains("changed admitted order terms")
            );
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
        }
        let production = dir.path().join("production.jsonl");
        let mut journal = crate::recovery::tests::working_journal(&production, true);
        let before = std::fs::read(&production).unwrap();
        intent.initial_submission_event(
            &cmd,
            Environment::Production.account_id("account").unwrap(),
            None,
            12.into(),
        );
        assert!(journal.admit_submit(intent).is_err());
        assert_eq!(std::fs::read(&production).unwrap(), before);
    }

    #[rstest::rstest]
    fn dispatch_requires_original_metadata_and_current_terms_after_wait() {
        let mut order = prepared();
        let (_, initial) = fixture();
        let mut revision = initial.clone();
        revision.id = "revision".into();
        revision.supersedes = Some(initial.id.clone());
        revision.available_at = 14_u64.into();
        let book = TermsBook::new(vec![initial, revision]).unwrap();

        assert!(order.dispatch_time_left(10.into(), 5, None).is_err());
        assert_eq!(
            order.dispatch_time_left(13.into(), 5, Some(&book)).unwrap(),
            Duration::from_nanos(2)
        );
        assert!(order.dispatch_time_left(14.into(), 5, Some(&book)).is_err());
        order.dispatch_time_left(15.into(), 5, None).unwrap();
        // Metadata predates preparation. A larger dispatch budget cannot extend its lifetime.
        assert!(order.dispatch_time_left(16.into(), 50, None).is_err());
        assert!(order.dispatch_time_left(14.into(), 3, None).is_err());

        order.dispatch_window.as_mut().unwrap().effective_to = Some(13.into());
        let serialized = serde_json::to_value(&order).unwrap();
        let restored: PreparedOrder = serde_json::from_value(serialized.clone()).unwrap();
        assert_eq!(
            restored.dispatch_time_left(12.into(), 5, None).unwrap(),
            Duration::from_nanos(1)
        );
        assert!(restored.dispatch_time_left(13.into(), 5, None).is_err());
        let body = restored.request_body().unwrap();
        assert!(body.get("dispatch_window").is_none());

        let mut legacy = serialized;
        legacy.as_object_mut().unwrap().remove("dispatch_window");
        let retained: PreparedOrder = serde_json::from_value(legacy.clone()).unwrap();
        retained.validate().unwrap();
        assert_eq!(serde_json::to_value(&retained).unwrap(), legacy);
        assert_eq!(retained.cancel_body(), restored.cancel_body());
        assert!(retained.dispatch_time_left(12.into(), 5, None).is_err());
    }

    pub(crate) fn prepared() -> PreparedOrder {
        prepared_for(InstrumentFamily::Share)
    }

    pub(crate) fn prepared_for(family: InstrumentFamily) -> PreparedOrder {
        let (mut v, t) = fixture();
        v.manifest.family = family;
        PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("client"),
            &v,
            &t,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(10025, 2)),
            11_u64.into(),
            5,
        )
        .unwrap()
    }
    pub(crate) fn bond_fixture() -> (VerifiedInstrument, DatedTerms) {
        let (mut verified, mut terms) = fixture();
        verified.manifest.family = InstrumentFamily::Bond;
        verified.manifest.mapping.lot_size = 1;
        verified.source = json!({"instrument": {
            "nominal":{"currency":"rub","units":"1000","nano":0},
            "initialNominal":{"currency":"rub","units":"1000","nano":0},
            "aciValue":{"currency":"rub","units":"2","nano":0},
            "floatingCouponFlag":false,"perpetualFlag":false,"amortizationFlag":false
        }});
        terms.money.lot_size = Decimal::ONE;
        terms.money.quotation = QuoteConvention::CleanPercent {
            nominal: Decimal::from(1000),
            nominal_currency: Currency::RUB(),
            nominal_fx: None,
        };
        (verified, terms)
    }

    pub(crate) fn floating_bond_fixture() -> (VerifiedInstrument, DatedTerms) {
        let (mut issue, terms) = bond_fixture();
        let row = &mut issue.source["instrument"];
        row["floatingCouponFlag"] = json!(true);
        row["indexedNominalFlag"] = json!(false);
        row["couponQuantityPerYear"] = json!(2);
        row["placementDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["maturityDate"] = json!("1970-01-01T00:00:00.000000100Z");
        (issue, terms)
    }

    #[rstest::rstest]
    fn floating_bond_replacement_preserves_contract_across_coupon_reset() {
        let (issue, terms) = floating_bond_fixture();
        let prepare = |item: &VerifiedInstrument, price: i64| {
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("COUPON"),
                item,
                &terms,
                OrderSide::Sell,
                OrderInstruction::LimitDay,
                Decimal::ONE,
                Some(price.into()),
                12.into(),
                5,
            )
            .unwrap()
            .with_production_bond_nominal(item.production_bond_order_nominal().unwrap())
            .unwrap()
        };
        let original = prepare(&issue, 90);
        let mut current = issue.clone();
        current.source["instrument"]["aciValue"]["units"] = json!("0");
        prepare(&current, 91)
            .validate_replacement(&original)
            .unwrap();
        current.source["instrument"]["couponQuantityPerYear"] = json!(4);
        assert!(
            prepare(&current, 91)
                .validate_replacement(&original)
                .is_err()
        );
        let mut corrupted = original.clone();
        corrupted.floating_bond_contract = Some("invalid".into());
        assert!(corrupted.validate().is_err());
        let mut legacy = original;
        legacy.floating_bond_contract = None;
        assert!(!legacy.matches_listing(&issue));
        assert!(prepare(&issue, 91).validate_replacement(&legacy).is_err());
    }

    #[rstest::rstest]
    fn reported_bond_replacement_checks_dirty_limit_ownership_and_batch_scope() {
        use nautilus_common::messages::execution::BatchModifyOrders;
        use nautilus_model::{
            events::OrderPendingUpdate,
            financial::{QuantityUnit, TermsBook},
            identifiers::VenueOrderId,
            instruments::{Bond, bond::BondOrderEconomics},
            orders::stubs::TestOrderEventStubs,
        };

        let (verified, terms) = bond_fixture();
        let instrument = terms.instrument;
        let money = terms.money;
        let book = TermsBook::new(vec![terms]).unwrap();
        let bond = Bond::new(
            instrument,
            instrument.symbol,
            1.into(),
            100.into(),
            2.into(),
            2.into(),
            2,
            &book,
        )
        .unwrap();
        let client = ClientId::from("TBANK");
        let account = AccountId::from("TBANK_PRODUCTION-account");
        let mut cache = Cache::default();
        cache.add_bond_definition(bond, &book).unwrap();
        let rub = Currency::RUB();
        let total = Money::from_decimal_exact(Decimal::from(3006), rub).unwrap();
        let balance = AccountBalance::new_checked(total, total, Money::zero(rub)).unwrap();
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(rub),
        );
        cache.add_account(AccountAny::from(state)).unwrap();
        cache.add_client_account(client, account);
        let mut native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(3))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        native
            .apply(TestOrderEventStubs::submitted(&native, account))
            .unwrap();
        native
            .apply(TestOrderEventStubs::accepted(
                &native,
                account,
                VenueOrderId::from("V0"),
            ))
            .unwrap();
        let change = ModifyOrder::new(
            native.trader_id(),
            Some(client),
            native.strategy_id(),
            instrument,
            native.client_order_id(),
            native.venue_order_id(),
            Some(Quantity::from(2)),
            None,
            None,
            UUID4::new(),
            12.into(),
            None,
            None,
            None,
        );
        cache.add_order(native, None, Some(client), false).unwrap();
        let cache = Rc::new(RefCell::new(cache));
        let mut clock = VirtualClock::new();
        clock.advance_time(12.into(), true);
        let clock: Rc<RefCell<dyn Clock>> = Rc::new(RefCell::new(clock));
        let portfolio = Portfolio::new(clock.clone(), cache.clone(), None);
        let mut risk =
            RiskEngine::new(RiskEngineConfig::default(), portfolio, clock, cache.clone());
        let (handler, execution) = get_typed_into_message_saving_handler::<TradingCommand>(None);
        msgbus::register_trading_command_endpoint(
            MessagingSwitchboard::exec_engine_queue_execute(),
            handler,
        );
        let (handler, events) = get_typed_into_message_saving_handler::<OrderEventAny>(None);
        msgbus::register_order_event_endpoint(MessagingSwitchboard::exec_engine_process(), handler);
        risk.register_bond_submit_route(instrument, Rc::new(|_, _| unreachable!()))
            .unwrap();
        risk.execute(TradingCommand::ModifyOrder(change.clone()));
        risk.register_reported_bond_modify_route(
            instrument,
            client,
            account,
            Rc::new(move |cmd, order| {
                let consideration = money.bond_consideration(
                    cmd.price.or(order.price()).unwrap().as_decimal(),
                    cmd.quantity.unwrap_or(order.quantity()).as_decimal(),
                    QuantityUnit::Native,
                    verified.bond_accrued()?,
                )?;
                Ok(BondOrderEconomics {
                    cash_required: consideration.dirty()?,
                    consideration,
                    title_required: Decimal::ZERO,
                })
            }),
        )
        .unwrap();
        let batch = |changes| {
            TradingCommand::ModifyOrders(BatchModifyOrders::new(
                change.trader_id,
                change.client_id,
                change.strategy_id,
                instrument,
                changes,
                UUID4::new(),
                change.ts_init,
                None,
                None,
                None,
            ))
        };
        risk.set_max_notional_per_order(instrument, Decimal::from(2003));
        risk.execute(TradingCommand::ModifyOrder(change.clone()));
        risk.set_max_notional_per_order(instrument, Decimal::from(5000));
        let mut wrong = change.clone();
        wrong.quantity = Some(Quantity::from(4));
        risk.execute(TradingCommand::ModifyOrder(wrong));
        let mut wrong = change.clone();
        wrong.client_id = Some(ClientId::from("OTHER"));
        risk.execute(TradingCommand::ModifyOrder(wrong));
        let mut wrong = change.clone();
        wrong.price = Some(Price::from("100.01"));
        risk.execute(TradingCommand::ModifyOrder(wrong));
        risk.execute(batch(vec![change.clone(), change.clone()]));
        assert!(execution.get_messages().is_empty());
        assert_eq!(events.get_messages().len(), 7);

        risk.set_max_notional_per_order(instrument, Decimal::from(2004));
        risk.execute(TradingCommand::ModifyOrder(change.clone()));
        risk.execute(batch(vec![change.clone()]));
        assert!(matches!(
            execution.get_messages().as_slice(),
            [
                TradingCommand::ModifyOrder(_),
                TradingCommand::ModifyOrders(_)
            ]
        ));

        let mut peer = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument)
            .client_order_id(ClientOrderId::from("other-bond"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(1))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        peer.apply(TestOrderEventStubs::submitted(&peer, account))
            .unwrap();
        peer.apply(TestOrderEventStubs::accepted(
            &peer,
            account,
            VenueOrderId::from("V1"),
        ))
        .unwrap();
        let mut first = change.clone();
        first.quantity = None;
        first.command_id = UUID4::new();
        first.price = Some(Price::from("99.00"));
        let mut second = first.clone();
        second.command_id = UUID4::new();
        second.client_order_id = peer.client_order_id();
        second.venue_order_id = peer.venue_order_id();
        cache
            .borrow_mut()
            .add_order(peer, None, Some(client), false)
            .unwrap();
        let balance = AccountBalance::new_checked(
            Money::from("7014 RUB"),
            Money::from("4008 RUB"),
            Money::from("3006 RUB"),
        )
        .unwrap();
        let funded = AccountState::new(
            account,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            11.into(),
            11.into(),
            Some(rub),
        );
        cache.borrow_mut().update_account_state(&funded).unwrap();
        risk.set_max_notional_per_order(instrument, Decimal::from(4000));
        // Each change fits on its own. Together they cost 3968 RUB.
        risk.execute(batch(vec![first.clone(), second.clone()]));
        assert_eq!(execution.get_messages().len(), 2);
        assert_eq!(events.get_messages().len(), 9);
        // 4 * (750 + 2) exceeds the wallet only after accrued interest.
        first.price = Some(Price::from("75.00"));
        second.price = first.price;
        risk.execute(batch(vec![first.clone(), second.clone()]));
        assert_eq!(execution.get_messages().len(), 2);
        assert_eq!(events.get_messages().len(), 11);
        first.price = Some(Price::from("74.95"));
        second.price = first.price;
        risk.execute(batch(vec![first.clone(), second.clone()]));
        assert_eq!(
            execution.get_messages().len(),
            3,
            "{:?}",
            events.get_messages().last()
        );
        assert_eq!(events.get_messages().len(), 11);

        first.command_id = UUID4::new();
        second.command_id = UUID4::new();
        first.quantity = Some(Quantity::from(4));
        first.price = Some(Price::from("50.00"));
        second.price = Some(Price::from("99.00"));
        risk.execute(batch(vec![first.clone(), second.clone()]));
        assert_eq!(execution.get_messages().len(), 3);
        assert_eq!(events.get_messages().len(), 13);

        // A size-only reduction and a reprice cost 2 * 1002 + 992 RUB.
        first.command_id = UUID4::new();
        second.command_id = UUID4::new();
        first.quantity = Some(Quantity::from(2));
        first.price = None;
        risk.execute(batch(vec![first.clone(), second.clone()]));
        assert_eq!(execution.get_messages().len(), 4);
        assert_eq!(events.get_messages().len(), 13);

        cache
            .borrow_mut()
            .set_execution_stream_check(client, Some(Box::new(|| false)));
        first.command_id = UUID4::new();
        second.command_id = UUID4::new();
        risk.execute(batch(vec![first.clone(), second.clone()]));
        assert_eq!(execution.get_messages().len(), 4);
        let denied = events.get_messages();
        assert_eq!(denied.len(), 15);
        for event in &denied[13..] {
            assert!(
                event
                    .message()
                    .unwrap()
                    .contains("Execution streams not ready")
            );
        }

        cache.borrow_mut().set_execution_stream_check(client, None);

        for cmd in [&mut first, &mut second] {
            cmd.command_id = UUID4::new();
            let marker = OrderPendingUpdate::new(
                cmd.trader_id,
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                Some(account),
                UUID4::new(),
                cmd.ts_init,
                cmd.ts_init,
                false,
                cmd.venue_order_id,
                cmd.quantity,
                Some(cmd.command_id),
            );
            cache
                .borrow_mut()
                .update_order(&OrderEventAny::PendingUpdate(marker))
                .unwrap();
        }
        // Neither another request for the same order nor a subset can
        // claim the reservations of the pending batch.
        let mut unrelated = second.clone();
        unrelated.command_id = UUID4::new();
        risk.execute(batch(vec![first.clone(), unrelated]));
        risk.execute(TradingCommand::ModifyOrder(first.clone()));
        assert_eq!(execution.get_messages().len(), 4);
        risk.execute(batch(vec![first, second]));
        assert_eq!(execution.get_messages().len(), 5);
    }

    #[rstest::rstest]
    #[case::sandbox(false, InstrumentFamily::Share, OrderSide::Buy)]
    #[case::production(true, InstrumentFamily::Share, OrderSide::Buy)]
    #[case::production_bond(true, InstrumentFamily::Bond, OrderSide::Buy)]
    #[case::production_bond_sale(true, InstrumentFamily::Bond, OrderSide::Sell)]
    #[case::sandbox_bond(false, InstrumentFamily::Bond, OrderSide::Buy)]
    #[case::sandbox_bond_sale(false, InstrumentFamily::Bond, OrderSide::Sell)]
    #[case::delivery(false, InstrumentFamily::Currency, OrderSide::Buy)]
    #[case::delivery_sale(false, InstrumentFamily::Currency, OrderSide::Sell)]
    #[case::future(false, InstrumentFamily::Future, OrderSide::Buy)]
    #[case::future_sale(false, InstrumentFamily::Future, OrderSide::Sell)]
    #[case::option(false, InstrumentFamily::Option, OrderSide::Buy)]
    #[case::option_sale(false, InstrumentFamily::Option, OrderSide::Sell)]
    fn replacement_chain_recovers_only_missing_native_updates(
        #[case] production: bool,
        #[case] family: InstrumentFamily,
        #[case] side: OrderSide,
    ) {
        use nautilus_model::{
            events::OrderPendingUpdate, identifiers::VenueOrderId,
            orders::stubs::TestOrderEventStubs,
        };

        use crate::execution_client::retained_replacement_updates;

        let bond = family == InstrumentFamily::Bond;
        let (mut verified, mut terms) = if bond { bond_fixture() } else { fixture() };
        if matches!(family, InstrumentFamily::Option | InstrumentFamily::Future) {
            verified.manifest.family = family;

            if family == InstrumentFamily::Future {
                terms.money.quotation = QuoteConvention::Points {
                    tick_value: Decimal::new(25, 2),
                };
            }
        }

        if family == InstrumentFamily::Currency {
            verified.manifest.family = family;
            terms.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            };
        }
        let lot = verified.manifest.mapping.lot_size;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("client"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(10025, 2)),
            11.into(),
            5,
        )
        .unwrap();

        let initial = if production && bond {
            order
                .with_production_bond_nominal(Decimal::from(1000))
                .unwrap()
        } else {
            order
        };
        let id = initial.client_order_id();
        let instrument = initial.instrument();
        let scope = production.then_some(instrument);
        let account = if production {
            AccountId::from("TBANK_PRODUCTION-account")
        } else {
            AccountId::from("TBANK_SANDBOX-account")
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("replace.jsonl");
        let mut journal = OrderJournal::create_scoped(&path, "account", scope).unwrap();

        if production {
            journal
                .retain_rest_spot_baseline(crate::history_recovery::ReconciledSpotHistory {
                    contract_postings: None,
                    bond_principal: vec![],
                    bond_coupons: vec![],
                    dividends: vec![],
                    transfers: None,
                    account: "account".into(),
                    opened_at: 1.into(),
                    as_of: 10.into(),
                    cash_nanos: 5_000_000_000_000,
                    positions: std::collections::HashMap::new(),
                    executions: vec![],
                    orders: std::collections::HashMap::new(),
                })
                .unwrap();
        }
        let mut native = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument)
            .client_order_id(id)
            .side(side)
            .quantity(Quantity::from(20))
            .price(Price::from("100.25"))
            .time_in_force(TimeInForce::Day)
            .build();
        native
            .apply(TestOrderEventStubs::submitted(&native, account))
            .unwrap();
        native
            .apply(TestOrderEventStubs::accepted(
                &native,
                account,
                VenueOrderId::from("V0"),
            ))
            .unwrap();
        let mut prior = BrokerOrderObservation {
            request_id: initial.request_id(),
            venue_order_id: "V0".into(),
            status: BrokerOrderStatus::New,
            lots_requested: 20 / i64::from(lot),
            lots_executed: 0,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(12.into()),
        };
        journal.admit_submit(initial).unwrap();
        journal.observe(prior.clone()).unwrap();
        let oldest = native.clone();

        for (at, venue, units, price) in [
            (14_u64, "V1", 10, None),
            (
                18,
                "V2",
                30,
                Some(Price::from(if side == OrderSide::Buy {
                    "100.00"
                } else {
                    "101.00"
                })),
            ),
        ] {
            let cmd = ModifyOrder::new(
                native.trader_id(),
                Some(ClientId::from("TBANK")),
                native.strategy_id(),
                instrument,
                id,
                native.venue_order_id(),
                Some(Quantity::from(units)),
                price,
                None,
                UUID4::new(),
                at.into(),
                None,
                None,
                None,
            );
            let pending = OrderPendingUpdate::new(
                native.trader_id(),
                native.strategy_id(),
                instrument,
                id,
                Some(account),
                UUID4::new(),
                at.into(),
                at.into(),
                false,
                native.venue_order_id(),
                native.pending_update_quantity(cmd.quantity),
                Some(cmd.command_id),
            );
            native.apply(OrderEventAny::PendingUpdate(pending)).unwrap();
            let denied =
                crate::command_outcomes::modification_denial(&journal, account, &cmd, &native)
                    .unwrap();
            let mut refused = native.clone();
            refused.apply(denied).unwrap();
            assert_eq!(refused.status(), OrderStatus::Accepted);
            assert_eq!(refused.quantity(), native.quantity());
            let original = &journal.order(prior.request_id).unwrap().clone();
            let prepare = |command: &ModifyOrder| {
                original.prepare_replacement(command, &native, &verified, &terms, at.into(), 10)
            };
            let mut unrelated = cmd.clone();
            unrelated.command_id = UUID4::new();
            assert!(prepare(&unrelated).is_err());
            let mut concurrent = native.clone();
            let mut marker = pending;
            marker.event_id = UUID4::new();
            marker.causation_id = Some(unrelated.command_id);
            concurrent
                .apply(OrderEventAny::PendingUpdate(marker))
                .unwrap();

            for change in [&cmd, &unrelated] {
                assert!(
                    original
                        .prepare_replacement(change, &concurrent, &verified, &terms, at.into(), 10)
                        .is_err()
                );
            }
            let mut bad = cmd.clone();
            bad.quantity = Some(if bond {
                Quantity::from("1.5")
            } else {
                Quantity::from(15)
            });
            assert!(prepare(&bad).is_err());
            bad.price = None;
            bad.quantity = Some(native.quantity());
            assert!(prepare(&bad).is_err());
            bad.venue_order_id = Some(VenueOrderId::from("UNKNOWN"));
            bad.quantity = cmd.quantity;
            assert!(prepare(&bad).is_err());
            let replacement = prepare(&cmd).unwrap();
            let request = replacement.request_id();
            let body = replacement
                .replace_body(original, &prior.venue_order_id)
                .unwrap();
            assert_eq!(body["quantity"], (units / lot).to_string());
            assert_eq!(body["confirmMarginTrade"], false);
            assert_eq!(body["idempotencyKey"], cmd.command_id.to_string());
            assert_eq!(body["orderId"], prior.venue_order_id);
            if family == InstrumentFamily::Currency {
                assert_eq!(body["priceType"], "PRICE_TYPE_CURRENCY");
                assert_eq!(body["price"]["units"], "1");
                assert_eq!(
                    body["price"]["nano"],
                    match (price, side) {
                        (None, _) => 2_500_000,
                        (Some(_), OrderSide::Buy) => 0,
                        (Some(_), OrderSide::Sell) => 10_000_000,
                    }
                );
                let mut raw = json!({"initialSecurityPrice":body["price"]});
                raw["initialSecurityPrice"]["currency"] = json!("rub");
                replacement.verify_class_limit(&raw, &terms).unwrap();
                let mut changed = terms.clone();
                changed.money.quotation = QuoteConvention::CurrencyPerQuoteNominal {
                    quote_nominal: Decimal::ONE,
                };
                assert!(replacement.verify_class_limit(&raw, &changed).is_err());
                assert!(
                    original
                        .prepare_replacement(&cmd, &native, &verified, &changed, at.into(), 10)
                        .is_err()
                );
            }

            if matches!(family, InstrumentFamily::Option | InstrumentFamily::Future) {
                let (unit, currency) = if family == InstrumentFamily::Future {
                    ("PRICE_TYPE_POINT", "pt.")
                } else {
                    ("PRICE_TYPE_CURRENCY", "rub")
                };
                assert_eq!(body["priceType"], unit);
                let mut raw = json!({"initialSecurityPrice":body["price"]});
                raw["initialSecurityPrice"]["currency"] = json!(currency);
                replacement.verify_class_limit(&raw, &terms).unwrap();
                let mut conflict = replacement.clone();

                if family == InstrumentFamily::Future {
                    conflict.futures_tick = None;
                    assert!(conflict.validate_replacement(original).is_err());
                } else {
                    conflict.native_price = Some(Decimal::from(77));
                    assert!(conflict.verify_class_limit(&raw, &terms).is_err());
                }
                raw["initialSecurityPrice"]["nano"] = json!(1);
                assert!(replacement.verify_class_limit(&raw, &terms).is_err());
                let mut changed = terms.clone();
                changed.money.quotation = QuoteConvention::Points {
                    tick_value: Decimal::new(26, 2),
                };
                assert!(
                    original
                        .prepare_replacement(&cmd, &native, &verified, &changed, at.into(), 10)
                        .is_err()
                );
            }

            if bond {
                assert_eq!(body["priceType"], "PRICE_TYPE_POINT");
                let units = if price.is_some() && side == OrderSide::Sell {
                    "101"
                } else {
                    "100"
                };
                assert_eq!(body["price"]["units"], units);
                assert_eq!(
                    body["price"]["nano"],
                    if price.is_some() { 0 } else { 250_000_000 }
                );

                if production {
                    assert_eq!(replacement.query_body()["priceType"], "PRICE_TYPE_CURRENCY");
                    let check = |units: &str, nano: i32| {
                        replacement.verify_cash_limit_price(
                    &json!({"initialSecurityPrice":{"currency":"rub","units":units,"nano":nano}}))
                    };
                    let clean = match (price, side) {
                        (None, _) => "1002",
                        (Some(_), OrderSide::Buy) => "1000",
                        (Some(_), OrderSide::Sell) => "1010",
                    };
                    let nano = if price.is_some() { 0 } else { 500_000_000 };
                    check(clean, nano).unwrap();
                    assert!(check(clean, nano + 1).is_err());
                    assert!(check(units, nano / 2).is_err());
                } else {
                    assert_eq!(replacement.query_body()["priceType"], "PRICE_TYPE_POINT");
                    let mut raw = json!({"initialSecurityPrice":body["price"]});
                    raw["initialSecurityPrice"]["currency"] = json!("pt.");
                    replacement.verify_class_limit(&raw, &terms).unwrap();
                    raw["initialSecurityPrice"]["nano"] = json!(1);
                    assert!(replacement.verify_class_limit(&raw, &terms).is_err());
                    let mut other = verified.clone();
                    other.source["instrument"]["nominal"]["units"] = json!("500");
                    assert!(
                        original
                            .prepare_replacement(&cmd, &native, &other, &terms, at.into(), 10)
                            .is_err()
                    );
                }
                let mut changed = replacement.clone();
                changed.price_nanos = Some(1);
                assert!(changed.validate_replacement(original).is_err());
                changed.price_nanos = replacement.price_nanos;
                changed.production_bond_nominal = Some(Decimal::from(500));
                assert!(changed.validate_replacement(original).is_err());
                changed.production_bond_nominal = replacement.production_bond_nominal;
                changed.terms_id.push('X');
                assert!(changed.validate_replacement(original).is_err());
            }
            journal
                .admit_replace(prior.request_id, replacement)
                .unwrap();
            drop(journal);
            journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
            assert_eq!(journal.unconfirmed_replacement(), Some(request));
            assert!(
                crate::command_outcomes::modification_denial(&journal, account, &cmd, &native)
                    .is_none()
            );
            assert!(retained_replacement_updates(&journal, request, &native).is_err());
            let next = BrokerOrderObservation {
                request_id: request,
                venue_order_id: venue.into(),
                lots_requested: i64::from(units / lot),
                order_date: Some((at + 1).into()),
                observed_at: (at + 2).into(),
                ..prior.clone()
            };
            let mut mismatch = next.clone();
            mismatch.lots_requested = prior.lots_requested;
            assert!(journal.observe(mismatch).is_err());
            journal.observe(next.clone()).unwrap();
            assert!(journal.confirm_replace(request).is_err());
            prior.status = BrokerOrderStatus::Cancelled;
            prior.observed_at = (at + 2).into();
            journal.observe(prior).unwrap();
            journal.confirm_replace(request).unwrap();
            drop(journal);
            journal = OrderJournal::reopen_scoped(&path, "account", scope).unwrap();
            assert_eq!(
                journal
                    .current_query_request(id, Some(VenueOrderId::from("V0")))
                    .unwrap(),
                request
            );
            assert!(
                journal
                    .current_query_request(id, Some(VenueOrderId::from("OTHER")))
                    .is_err()
            );
            assert!(
                journal
                    .current_query_request(ClientOrderId::from("foreign"), None)
                    .is_err()
            );

            for cause in [None, Some(UUID4::new())] {
                let mut events = native.events_ref().to_vec();
                let Some(OrderEventAny::PendingUpdate(marker)) = events.last_mut() else {
                    panic!("expected pending modification");
                };
                marker.causation_id = cause;
                let other = OrderAny::from_events(events).unwrap();
                assert!(retained_replacement_updates(&journal, request, &other).is_err());
            }

            let mut overlap = native.clone();
            let mut other = pending;
            other.event_id = UUID4::new();
            other.causation_id = Some(UUID4::new());
            overlap.apply(OrderEventAny::PendingUpdate(other)).unwrap();
            assert!(retained_replacement_updates(&journal, request, &overlap).is_err());
            let mut events = overlap.events_ref().to_vec();
            let last = events.len() - 1;
            events.swap(last - 1, last);
            let reversed = OrderAny::from_events(events).unwrap();
            assert!(retained_replacement_updates(&journal, request, &reversed).is_err());

            let mut events = native.events_ref().to_vec();
            let Some(OrderEventAny::PendingUpdate(marker)) = events.last_mut() else {
                panic!("expected pending modification");
            };
            marker.venue_order_id = Some(VenueOrderId::from("other"));
            let wrong_venue = OrderAny::from_events(events).unwrap();
            assert!(retained_replacement_updates(&journal, request, &wrong_venue).is_err());
            let events = retained_replacement_updates(&journal, request, &native).unwrap();
            assert_eq!(events.len(), 1);
            assert!(matches!(&events[0], OrderEventAny::Updated(update)
                if update.causation_id == Some(request)));

            for event in events {
                native.apply(event).unwrap();
            }
            assert_eq!(native.quantity(), Quantity::from(units));
            assert_eq!(native.leaves_qty(), native.quantity());
            assert_eq!(native.price(), price.or(oldest.price()));
            assert_eq!(native.venue_order_id(), Some(VenueOrderId::from(venue)));
            assert_eq!(native.status(), OrderStatus::Accepted);
            assert!(
                retained_replacement_updates(&journal, request, &native)
                    .unwrap()
                    .is_empty()
            );
            prior = next;
        }
        let mut recovered = oldest;
        let events = retained_replacement_updates(&journal, prior.request_id, &recovered).unwrap();
        assert_eq!(events.len(), 2);

        for event in events {
            recovered.apply(event).unwrap();
        }
        assert_eq!(recovered.quantity(), native.quantity());
        assert_eq!(recovered.price(), native.price());
        assert_eq!(recovered.venue_order_id(), native.venue_order_id());
        assert_eq!(journal.pending(), vec![prior.request_id]);
    }

    #[rstest::rstest]
    fn exact_order_price_and_lots_no_margin_consent() {
        let order = prepared();
        let body = order.request_body().unwrap();
        assert_eq!(body["quantity"], json!("2"));
        assert_eq!(body["price"], json!({"units":"100","nano":250_000_000}));
        assert_eq!(body["confirmMarginTrade"], json!(false));
        let (v, t) = fixture();
        assert!(
            PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from("other"),
                &v,
                &t,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                Decimal::from(11),
                Some(Decimal::ONE),
                11_u64.into(),
                5
            )
            .is_err()
        );
        assert!(ratio(Decimal::ONE, Decimal::from(3), 9).is_err());
    }

    #[rstest::rstest]
    #[case(
        InstrumentFamily::Fund,
        10250,
        "PRICE_TYPE_CURRENCY",
        "102",
        500_000_000
    )]
    #[case(
        InstrumentFamily::Option,
        10250,
        "PRICE_TYPE_CURRENCY",
        "102",
        500_000_000
    )]
    #[case(
        InstrumentFamily::Currency,
        10250,
        "PRICE_TYPE_CURRENCY",
        "1",
        25_000_000
    )]
    #[case(InstrumentFamily::Bond, 10250, "PRICE_TYPE_POINT", "102", 500_000_000)]
    #[case(InstrumentFamily::Future, -10250, "PRICE_TYPE_POINT", "-102", -500_000_000)]
    fn limit_request_preserves_family_price_units(
        #[case] family: InstrumentFamily,
        #[case] native_price_cents: i64,
        #[case] price_type: &str,
        #[case] units: &str,
        #[case] nano: i32,
    ) {
        let (mut verified, mut terms) = fixture();
        verified.manifest.family = family;
        terms.money.quotation = match family {
            InstrumentFamily::Fund | InstrumentFamily::Option => QuoteConvention::CurrencyPerUnit,
            InstrumentFamily::Currency => QuoteConvention::CurrencyPerQuoteNominal {
                quote_nominal: Decimal::from(100),
            },
            InstrumentFamily::Bond => QuoteConvention::CleanPercent {
                nominal: Decimal::from(1000),
                nominal_currency: terms.money.currency,
                nominal_fx: None,
            },
            InstrumentFamily::Future => QuoteConvention::Points {
                tick_value: Decimal::from(10),
            },
            InstrumentFamily::Share => unreachable!(),
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("client"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(native_price_cents, 2)),
            11_u64.into(),
            5,
        )
        .unwrap();
        let body = order.request_body().unwrap();
        assert_eq!(body["quantity"], json!("2"));
        assert_eq!(body["priceType"], json!(price_type));
        assert_eq!(body["price"], json!({"units": units, "nano": nano}));
        assert_eq!(body["confirmMarginTrade"], json!(false));
    }

    #[rstest::rstest]
    #[case(OrderInstruction::Market, "TIME_IN_FORCE_DAY")]
    #[case(OrderInstruction::LimitDay, "TIME_IN_FORCE_DAY")]
    #[case(OrderInstruction::LimitIoc, "TIME_IN_FORCE_FILL_AND_KILL")]
    #[case(OrderInstruction::LimitFok, "TIME_IN_FORCE_FILL_OR_KILL")]
    fn retained_instruction_checks_reported_time_in_force(
        #[case] instruction: OrderInstruction,
        #[case] expected: &str,
    ) {
        let (verified, terms) = fixture();
        let market = instruction == OrderInstruction::Market;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("client"),
            &verified,
            &terms,
            OrderSide::Buy,
            instruction,
            Decimal::from(20),
            (!market).then_some(Decimal::new(10025, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let body = order.request_body().unwrap();
        assert_eq!(
            body.get("timeInForce").and_then(Value::as_str),
            (!market).then_some(expected)
        );
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":order.request_id.to_string(),
            "instrumentUid":"uid", "executionReportStatus":"EXECUTION_REPORT_STATUS_CANCELLED",
            "lotsRequested":"2","lotsExecuted":"0","direction":"ORDER_DIRECTION_BUY",
            "orderType":body["orderType"],
        });
        let decode = |row: &Value| BrokerOrderObservation::decode(&order, row.clone(), 12.into());
        decode(&raw).unwrap();

        for field in [
            json!("TIME_IN_FORCE_DAY"),
            json!("TIME_IN_FORCE_FILL_AND_KILL"),
            json!("TIME_IN_FORCE_FILL_OR_KILL"),
            json!("TIME_IN_FORCE_UNSPECIFIED"),
            json!("UNKNOWN"),
            json!(1),
            Value::Null,
        ] {
            let allowed = field == expected
                || (expected == "TIME_IN_FORCE_DAY" && field == "TIME_IN_FORCE_UNSPECIFIED");
            raw["timeInForce"] = field;
            assert_eq!(decode(&raw).is_ok(), allowed, "{raw}");
        }
    }

    #[rstest::rstest]
    fn new_day_acknowledgement_checks_the_unit_limit(
        #[values(InstrumentFamily::Share, InstrumentFamily::Fund)] family: InstrumentFamily,
        #[values(OrderSide::Buy, OrderSide::Sell)] side: OrderSide,
    ) {
        let (mut verified, terms) = fixture();
        verified.manifest.family = family;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("client"),
            &verified,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(10025, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let mut raw = json!({
            "orderId":"venue", "orderRequestId":order.request_id.to_string(),
            "instrumentUid":"uid", "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "lotsRequested":"2","lotsExecuted":"0","direction":order.request_body().unwrap()["direction"],
            "orderType":"ORDER_TYPE_LIMIT",
            "initialOrderPrice":{"currency":"rub","units":"2005"}
        });
        let decode = |row: &Value| BrokerOrderObservation::decode(&order, row.clone(), 12.into());
        assert!(order.is_new_cash_day_limit(&raw));
        assert!(decode(&raw).is_err());
        let ack = raw.clone();
        let confirm = |first: &Value, state: &Value| {
            BrokerOrderObservation::confirm_unpriced_acknowledgement(
                &order,
                first.clone(),
                12.into(),
                state.clone(),
                13.into(),
            )
        };
        assert!(confirm(&ack, &raw).is_err());
        raw["initialSecurityPrice"] = json!({"currency":"rub","units":"100","nano":250_000_000});
        decode(&raw).unwrap();
        let confirmed = confirm(&ack, &raw).unwrap();
        assert_eq!(confirmed.observed_at, UnixNanos::from(13_u64));

        for (field, value) in [
            ("timeInForce", json!("TIME_IN_FORCE_FILL_OR_KILL")),
            ("orderId", json!("another")),
            ("instrumentUid", json!("another")),
            ("initialSecurityPrice", Value::Null),
            (
                "initialSecurityPrice",
                json!({"currency":"rub","units":"100"}),
            ),
        ] {
            let mut invalid = ack.clone();
            invalid[field] = value;
            assert!(confirm(&invalid, &raw).is_err());
        }
        raw["initialSecurityPrice"]["nano"] = json!(250_000_001);
        assert!(confirm(&ack, &raw).is_err());
        assert!(decode(&raw).is_err());
        raw["initialSecurityPrice"]["nano"] = json!(249_999_999);
        assert!(decode(&raw).is_err());
        raw["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_FILL");
        raw["lotsExecuted"] = json!("2");
        raw["initialSecurityPrice"]["nano"] = if side == OrderSide::Buy {
            json!(240_000_000)
        } else {
            json!(260_000_000)
        };
        decode(&raw).unwrap();
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Share)]
    #[case(InstrumentFamily::Fund)]
    #[case(InstrumentFamily::Bond)]
    fn spot_reservation_tracks_partial_sales_under_original_terms(
        #[case] family: InstrumentFamily,
    ) {
        let bond = family == InstrumentFamily::Bond;
        let (mut verified, terms) = if bond { bond_fixture() } else { fixture() };
        verified.manifest.family = family;
        let lot = i64::from(verified.manifest.mapping.lot_size);
        let mut order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("sale"),
            &verified,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(3 * lot),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();

        if bond {
            order = order
                .with_production_bond_nominal(Decimal::from(1000))
                .unwrap();
        }
        let value = json!({"orderId":"venue","orderRequestId":order.request_id.to_string(),
            "instrumentUid":"uid","executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"3","lotsExecuted":"1","direction":"ORDER_DIRECTION_SELL","orderType":"ORDER_TYPE_LIMIT"});
        let mut obs = BrokerOrderObservation::decode(&order, value, 12.into()).unwrap();
        assert_eq!(
            order.remaining_spot_units(&obs, &verified).unwrap(),
            2 * lot
        );
        assert!(order.remaining_spot_buy_notional(&obs, &verified).is_err());
        let mut changed = verified.clone();
        changed.terms_id = "revised".into();
        assert!(order.remaining_spot_units(&obs, &changed).is_err());
        if bond {
            let mut changed = verified.clone();
            for key in ["nominal", "initialNominal"] {
                changed.source["instrument"][key]["units"] = json!("500");
            }
            assert!(order.remaining_spot_units(&obs, &changed).is_err());
        }
        let mut legacy = order.clone();
        legacy.listing = None;
        verified.manifest.mapping.lot_size *= 2;
        assert!(legacy.remaining_spot_units(&obs, &verified).is_err());
        verified.manifest.mapping.lot_size /= 2;
        obs.status = BrokerOrderStatus::Cancelled;
        assert!(order.remaining_spot_units(&obs, &verified).is_err());
    }

    #[rstest::rstest]
    fn remaining_buy_notional_uses_security_units_and_exact_limit_price() {
        let order = prepared();
        let (mut verified, _) = fixture();
        let value = json!({"orderId":"venue","orderRequestId":order.request_id.to_string(),
            "instrumentUid":"uid","executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"2","lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT"});
        let mut obs = BrokerOrderObservation::decode(&order, value, 12_u64.into()).unwrap();
        assert_eq!(
            order.remaining_spot_buy_notional(&obs, &verified).unwrap(),
            1_002_500_000_000
        );
        verified.manifest.mapping.lot_size = 1;
        assert!(order.remaining_spot_buy_notional(&obs, &verified).is_err());
        verified.manifest.mapping.lot_size = 10;
        obs.status = BrokerOrderStatus::Cancelled;
        assert!(order.remaining_spot_buy_notional(&obs, &verified).is_err());
    }

    #[rstest::rstest]
    fn aggregate_response_never_becomes_synthetic_fills() {
        let order = prepared();
        let value = json!({"orderId":"venue","orderRequestId":order.request_id.to_string(),
            "instrumentUid":"uid","executionReportStatus":"EXECUTION_REPORT_STATUS_PARTIALLYFILL",
            "lotsRequested":"2","lotsExecuted":"1","direction":"ORDER_DIRECTION_BUY","orderType":"ORDER_TYPE_LIMIT",
            "initialCommission":{"currency":"rub","units":"3"}});
        let obs = BrokerOrderObservation::decode(&order, value.clone(), 12_u64.into()).unwrap();
        assert!(!obs.stages_complete());
        assert!(obs.actual_commission.is_none());
        let mut wrong = value;
        wrong["lotsExecuted"] = json!("3");
        assert!(BrokerOrderObservation::decode(&order, wrong, 12_u64.into()).is_err());
    }
}

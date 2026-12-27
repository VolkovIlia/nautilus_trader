//! Account-scoped private execution observations. Actual Trade IDs and native
//! quantities are retained; no synthetic commission or order status is emitted.
//! Wire schema: RussianInvestments/investAPI@3eaf23a25f598fe483c913184acdbd9132bc68d2.
//! A failure permanently invalidates the session. Recovery is a separate operation.

use std::{collections::HashSet, fmt::Debug, time::Duration};

use anyhow::Context;
use nautilus_core::{
    UUID4, UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime,
};
use nautilus_model::enums::OrderSide;
use serde::{Deserialize, Serialize};
use tonic::Streaming;

use crate::{
    common::segment,
    grpc::{StreamRpc, open_rpc_stream, stream_init_time, timestamp},
    orders::{BrokerFillStage, BrokerOrderStatus, OrderInstruction, PreparedOrder},
    tbank::Environment,
};

mod wire {
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Request {
        #[prost(string, repeated, tag = "1")]
        pub(super) accounts: Vec<String>,
        #[prost(int32, optional, tag = "15")]
        pub(super) ping_delay_ms: Option<i32>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Response {
        #[prost(message, optional, tag = "1")]
        pub(super) trades: Option<OrderTrades>,
        #[prost(message, optional, tag = "2")]
        pub(super) ping: Option<Ping>,
        #[prost(message, optional, tag = "3")]
        pub(super) ack: Option<Ack>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct StateResponse {
        #[prost(message, optional, tag = "1")]
        pub(super) state: Option<OrderState>,
        #[prost(message, optional, tag = "2")]
        pub(super) ping: Option<Ping>,
        #[prost(message, optional, tag = "3")]
        pub(super) ack: Option<Ack>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct OrderState {
        #[prost(string, tag = "1")]
        pub(super) order_id: String,
        #[prost(string, optional, tag = "2")]
        pub(super) request_id: Option<String>,
        #[prost(message, optional, tag = "4")]
        pub(super) created_at: Option<prost_types::Timestamp>,
        #[prost(int32, tag = "5")]
        pub(super) status: i32,
        #[prost(int32, tag = "9")]
        pub(super) lot_size: i32,
        #[prost(int32, tag = "10")]
        pub(super) direction: i32,
        #[prost(int32, tag = "11")]
        pub(super) time_in_force: i32,
        #[prost(int32, tag = "12")]
        pub(super) order_type: i32,
        #[prost(string, tag = "13")]
        pub(super) account_id: String,
        #[prost(int64, tag = "27")]
        pub(super) requested: i64,
        #[prost(int64, tag = "28")]
        pub(super) executed: i64,
        #[prost(int64, optional, tag = "29")]
        pub(super) left: Option<i64>,
        #[prost(int64, optional, tag = "30")]
        pub(super) cancelled: Option<i64>,
        #[prost(message, repeated, tag = "33")]
        pub(super) trades: Vec<Trade>,
        #[prost(message, optional, tag = "35")]
        pub(super) completion_time: Option<prost_types::Timestamp>,
        #[prost(string, tag = "41")]
        pub(super) instrument_uid: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Ack {
        #[prost(int32, tag = "2")]
        pub(super) status: i32,
        #[prost(string, tag = "4")]
        pub(super) stream_id: String,
        #[prost(string, repeated, tag = "5")]
        pub(super) accounts: Vec<String>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Ping {
        #[prost(message, optional, tag = "1")]
        pub(super) time: Option<prost_types::Timestamp>,
        #[prost(string, tag = "2")]
        pub(super) stream_id: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct OrderTrades {
        #[prost(string, tag = "1")]
        pub(super) order_id: String,
        #[prost(message, optional, tag = "2")]
        pub(super) created_at: Option<prost_types::Timestamp>,
        #[prost(int32, tag = "3")]
        pub(super) direction: i32,
        #[prost(message, repeated, tag = "5")]
        pub(super) trades: Vec<Trade>,
        #[prost(string, tag = "6")]
        pub(super) account_id: String,
        #[prost(string, tag = "7")]
        pub(super) instrument_uid: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Trade {
        #[prost(message, optional, tag = "1")]
        pub(super) time: Option<prost_types::Timestamp>,
        #[prost(message, optional, tag = "2")]
        pub(super) price: Option<Quotation>,
        #[prost(int64, tag = "3")]
        pub(super) quantity: i64,
        #[prost(string, tag = "4")]
        pub(super) trade_id: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Quotation {
        #[prost(int64, tag = "1")]
        pub(super) units: i64,
        #[prost(int32, tag = "2")]
        pub(super) nano: i32,
    }
}

fn id(value: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !value.is_empty()
            && value.len() <= 128
            && value.trim() == value
            && !value.chars().any(char::is_control),
        "invalid private stream identity"
    );
    Ok(())
}

/// Genuine execution fact. Price remains a quotation, not inferred money.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PrivateTrade {
    pub trade_id: String,
    pub quantity: i64,
    pub quote_nanos: i128,
    pub execution_at: UnixNanos,
}

impl PrivateTrade {
    pub(crate) fn matches_stage(
        &self,
        order: &PreparedOrder,
        stage: &BrokerFillStage,
    ) -> anyhow::Result<bool> {
        Ok(self.trade_id == stage.trade_id
            && self.quantity == order.native_units(stage.lots)?
            && order.private_stage_price_matches(self.quote_nanos, stage)
            && execution_time_matches(self.execution_at, stage.execution_at))
    }

    pub(crate) fn matches_execution(&self, other: &Self) -> bool {
        self.trade_id == other.trade_id
            && self.quantity == other.quantity
            && self.quote_nanos == other.quote_nanos
            && execution_time_matches(self.execution_at, other.execution_at)
    }
}

pub(crate) fn execution_time_matches(left: UnixNanos, right: UnixNanos) -> bool {
    const NANOS_PER_MICROSECOND: u64 = 1_000;
    let left = left.as_u64();
    let right = right.as_u64();
    if left == right {
        return true;
    }

    // The sandbox serializes a trade at nanosecond precision in one stream
    // and at microsecond precision in another. Preserve both raw observations.
    let (coarse, fine) = if left.is_multiple_of(NANOS_PER_MICROSECOND) {
        (left, right)
    } else if right.is_multiple_of(NANOS_PER_MICROSECOND) {
        (right, left)
    } else {
        return false;
    };
    let floor = fine - fine % NANOS_PER_MICROSECOND;
    coarse == floor
        || (fine % NANOS_PER_MICROSECOND >= NANOS_PER_MICROSECOND / 2
            && floor.checked_add(NANOS_PER_MICROSECOND) == Some(coarse))
}

/// One account-bound private trade observation. It is not a complete order snapshot.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PrivateTradeBatch {
    pub session: UUID4,
    pub ordinal: u64,
    pub stream_id: String,
    pub account: String,
    pub venue_order_id: String,
    pub instrument_uid: String,
    pub side: OrderSide,
    pub created_at: UnixNanos,
    pub received_at: UnixNanos,
    pub trades: Vec<PrivateTrade>,
}

impl PrivateTradeBatch {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        for value in [
            &self.stream_id,
            &self.account,
            &self.venue_order_id,
            &self.instrument_uid,
        ] {
            id(value)?;
        }
        anyhow::ensure!(
            self.ordinal > 0
                && self.created_at.as_u64() > 0
                && self.created_at <= self.received_at
                && !self.trades.is_empty(),
            "invalid private observation"
        );
        let mut ids = HashSet::new();

        for trade in &self.trades {
            id(&trade.trade_id)?;
            anyhow::ensure!(
                ids.insert(&trade.trade_id)
                    && trade.quantity > 0
                    && trade.execution_at.as_u64() > 0
                    && trade.execution_at <= self.created_at,
                "invalid private trade fact"
            );
            anyhow::ensure!(
                i64::try_from(trade.quote_nanos / 1_000_000_000).is_ok(),
                "invalid quote range"
            );
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Gate {
    account: String,
    session: UUID4,
    stream_id: Option<String>,
    ordinal: u64,
    failed: bool,
}

impl Gate {
    fn new(account: String) -> Self {
        Self {
            account,
            session: UUID4::new(),
            stream_id: None,
            ordinal: 0,
            failed: false,
        }
    }
    fn accept_first_heartbeat(
        &mut self,
        ping: wire::Ping,
        order_gate: &Self,
        received: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.failed
                && self.stream_id.is_none()
                && order_gate.account == self.account
                && order_gate.stream_id.is_some()
                && !order_gate.failed,
            "private trades require a verified order stream for the same account",
        );
        id(&ping.stream_id)?;

        // Some sandbox TradesStream sessions begin with a heartbeat. The
        // paired OrderStateStream confirms the account, and every trade still
        // has to match the requested account before it reaches the journal.
        self.stream_id = Some(ping.stream_id.clone());
        self.accept(
            wire::Response {
                ping: Some(ping),
                ..Default::default()
            },
            received,
        )?;
        Ok(())
    }

    fn accept(
        &mut self,
        response: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<PrivateTradeBatch>> {
        anyhow::ensure!(!self.failed, "private session invalidated");
        let result = self.inner(response, received);
        if result.is_err() {
            self.failed = true;
            self.stream_id = None;
        }
        result
    }
    fn inner(
        &mut self,
        r: wire::Response,
        received: UnixNanos,
    ) -> anyhow::Result<Option<PrivateTradeBatch>> {
        anyhow::ensure!(
            usize::from(r.ack.is_some())
                + usize::from(r.ping.is_some())
                + usize::from(r.trades.is_some())
                == 1,
            "unexpected private stream payload"
        );
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .context("observation ordinal overflow")?;

        if let Some(ack) = r.ack {
            anyhow::ensure!(
                self.stream_id.is_none()
                    && ack.status == 1
                    && ack.accounts == [self.account.clone()],
                "private subscription refused or account mismatch"
            );
            id(&ack.stream_id)?;
            self.stream_id = Some(ack.stream_id);
            return Ok(None);
        }
        let stream_id = self
            .stream_id
            .as_ref()
            .context("private payload before acknowledgement")?;

        if let Some(ping) = r.ping {
            anyhow::ensure!(
                &ping.stream_id == stream_id,
                "private heartbeat stream mismatch"
            );
            let event = timestamp(ping.time.context("missing ping time")?)?;
            anyhow::ensure!(
                event.as_u64() > 0 && event <= received,
                "invalid private heartbeat time"
            );
            return Ok(None);
        }
        let row = r.trades.context("missing private trades")?;
        anyhow::ensure!(
            row.account_id == self.account,
            "private trade account mismatch"
        );
        let side = match row.direction {
            1 => OrderSide::Buy,
            2 => OrderSide::Sell,
            _ => anyhow::bail!("unknown private trade direction"),
        };
        let mut trades = Vec::with_capacity(row.trades.len());
        for trade in row.trades {
            let q = trade.price.context("missing private trade price")?;
            anyhow::ensure!(
                (-999_999_999..=999_999_999).contains(&q.nano)
                    && (q.units == 0 || q.nano == 0 || (q.units > 0) == (q.nano > 0)),
                "invalid private quotation"
            );
            trades.push(PrivateTrade {
                trade_id: trade.trade_id,
                quantity: trade.quantity,
                quote_nanos: i128::from(q.units) * 1_000_000_000 + i128::from(q.nano),
                execution_at: timestamp(trade.time.context("missing execution time")?)?,
            });
        }
        let batch = PrivateTradeBatch {
            session: self.session,
            ordinal: self.ordinal,
            stream_id: stream_id.clone(),
            account: row.account_id,
            venue_order_id: row.order_id,
            instrument_uid: row.instrument_uid,
            side,
            created_at: timestamp(row.created_at.context("missing message creation time")?)?,
            received_at: received,
            trades,
        };
        batch.validate()?;
        Ok(Some(batch))
    }
}

/// Private `TradesStream` session. Heartbeat timeout applies to
/// each read, including periods with no trades. ACK is not trading readiness.
pub struct PrivateTradeStream {
    stream: Streaming<wire::Response>,
    gate: Gate,
    heartbeat_timeout: Duration,
}
impl Debug for PrivateTradeStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(PrivateTradeStream))
            .field("acknowledged", &self.gate.stream_id.is_some())
            .field("failed", &self.gate.failed)
            .finish_non_exhaustive()
    }
}
impl PrivateTradeStream {
    pub(crate) async fn connect(
        environment: Environment,
        account: String,
        token: SecretString,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        segment(&account)?;
        anyhow::ensure!(
            (1..=120).contains(&timeout_secs),
            "invalid connection timeout"
        );
        let stream = open_rpc_stream(
            environment,
            token,
            wire::Request {
                accounts: vec![account.clone()],
                ping_delay_ms: Some(5000),
            },
            Duration::from_secs(timeout_secs),
            StreamRpc::PrivateTrades,
        )
        .await?;
        Ok(Self {
            stream,
            gate: Gate::new(account),
            heartbeat_timeout: Duration::from_secs(15),
        })
    }

    pub(crate) fn invalidate(&mut self) {
        self.gate.failed = true;
        self.gate.stream_id = None;
    }

    pub(crate) fn acknowledge<'a>(
        &'a mut self,
        orders: &'a PrivateOrderStream,
    ) -> impl Future<Output = anyhow::Result<()>> + Send + 'a {
        let orders_gate = &orders.gate;
        async move {
            anyhow::ensure!(
                !self.gate.failed && self.gate.stream_id.is_none(),
                "invalid acknowledgement state"
            );
            let result = async {
                let response = tokio::time::timeout(self.heartbeat_timeout, self.stream.message())
                    .await
                    .context(crate::grpc::Interrupted)
                    .context("private trade acknowledgement timeout")?
                    .map_err(|status| crate::grpc::stream_error(&status))?
                    .context(crate::grpc::Interrupted)
                    .context("private trade stream ended before acknowledgement")?;
                let received =
                    stream_init_time(response.ping.as_ref().and_then(|ping| ping.time)).await?;

                if response.ack.is_some() {
                    self.gate.accept(response, received)?;
                } else {
                    anyhow::ensure!(
                        response.trades.is_none(),
                        "private trade arrived before acknowledgement"
                    );
                    self.gate.accept_first_heartbeat(
                        response
                            .ping
                            .context("missing first private trades heartbeat")?,
                        orders_gate,
                        received,
                    )?;
                }
                anyhow::ensure!(
                    self.gate.stream_id.is_some(),
                    "private trade acknowledgement missing"
                );
                Ok(())
            }
            .await;

            if result.is_err() {
                self.invalidate();
            }
            result
        }
    }

    /// Read a trade observation, with valid heartbeats allowed during idle periods.
    /// Cancellation of this method by the caller requires discarding the session.
    pub async fn next_batch(&mut self) -> anyhow::Result<PrivateTradeBatch> {
        anyhow::ensure!(!self.gate.failed, "private session invalidated");
        // The first read must produce an acknowledgement (or fail). A ping
        // before acknowledgement is rejected by the gate.
        let result = async {
            loop {
                let response = tokio::time::timeout(self.heartbeat_timeout, self.stream.message())
                    .await
                    .context("private heartbeat timeout")?
                    .map_err(|status| anyhow::anyhow!("private stream error: {:?}", status.code()))?
                    .context("private stream ended")?;

                let received = stream_init_time(
                    response
                        .trades
                        .as_ref()
                        .and_then(|row| row.created_at)
                        .or_else(|| response.ping.as_ref().and_then(|ping| ping.time)),
                )
                .await?;

                if let Some(batch) = self.gate.accept(response, received)? {
                    return Ok::<_, anyhow::Error>(batch);
                }
            }
        }
        .await;

        if result.is_err() {
            self.gate.failed = true;
            self.gate.stream_id = None;
        }
        result
    }
}

/// Private cumulative order state. The order creation timestamp is not a
/// status change timestamp. Receipt time and optional completion are separate.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PrivateOrderState {
    pub session: UUID4,
    pub ordinal: u64,
    pub stream_id: String,
    pub account: String,
    pub venue_order_id: String,
    pub request_id: Option<String>,
    pub instrument_uid: String,
    pub side: OrderSide,
    pub status: BrokerOrderStatus,
    pub order_type: i32,
    pub time_in_force: i32,
    pub lot_size: i32,
    pub requested: i64,
    pub executed: i64,
    pub left: i64,
    pub cancelled: i64,
    pub created_at: Option<UnixNanos>,
    pub completion_at: Option<UnixNanos>,
    pub received_at: UnixNanos,
    pub trades: Vec<PrivateTrade>,
    /// A sparse sandbox NEW envelope before the exchange order is assigned.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub provisional: bool,
}

impl PrivateOrderState {
    fn trade_follows_creation(&self, trade: UnixNanos, created: UnixNanos) -> bool {
        // Immediate sandbox market fills may reuse the latest exchange trade time
        trade >= created
            || (self.order_type == 2
                && self.status == BrokerOrderStatus::Filled
                && self.request_id.is_some()
                && crate::orders::broker_timestamp_since_intent(trade, created))
    }

    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        self.validate_inner(false)
    }

    // Only the journal can corroborate an immediate sandbox limit fill.
    // Raw stream consumers must still reject an inverted creation clock.
    pub(crate) fn validate_journal_candidate(&self) -> anyhow::Result<()> {
        self.validate_inner(true)
    }

    fn validate_inner(&self, for_journal: bool) -> anyhow::Result<()> {
        for value in [
            &self.stream_id,
            &self.account,
            &self.venue_order_id,
            &self.instrument_uid,
        ] {
            id(value)?;
        }

        if let Some(request) = &self.request_id {
            id(request)?;
        }
        anyhow::ensure!(
            self.ordinal > 0
                && self.lot_size > 0
                && self.requested > 0
                && self.executed >= 0
                && self.left >= 0
                && self.cancelled >= 0,
            "invalid private order quantities"
        );
        anyhow::ensure!(
            self.executed
                .checked_add(self.left)
                .and_then(|n| n.checked_add(self.cancelled))
                == Some(self.requested),
            "private order lot accounting mismatch"
        );
        anyhow::ensure!(
            match self.status {
                BrokerOrderStatus::New => self.executed == 0 && self.cancelled == 0,
                BrokerOrderStatus::Partial =>
                    self.executed > 0 && self.executed < self.requested && self.left > 0,
                BrokerOrderStatus::Filled => self.executed == self.requested,
                BrokerOrderStatus::Cancelled => self.executed < self.requested && self.left == 0,
                BrokerOrderStatus::Rejected => self.executed == 0 && self.left == 0,
            },
            "private order status inconsistent with lots"
        );
        anyhow::ensure!(
            matches!(self.order_type, 1..=3) && matches!(self.time_in_force, 0..=3),
            "unsupported private order type or time in force"
        );
        anyhow::ensure!(
            self.created_at
                .is_none_or(|at| at.as_u64() > 0 && at <= self.received_at)
                && self.completion_at.is_none_or(|at| at.as_u64() > 0
                    && self.created_at.is_none_or(|created| at >= created)
                    && at <= self.received_at),
            "invalid private order timestamps: created={:?}, completed={:?}, received={}",
            self.created_at,
            self.completion_at,
            self.received_at
        );
        anyhow::ensure!(
            !self.provisional
                || (self.status == BrokerOrderStatus::New
                    && self.request_id.is_some()
                    && self.executed == 0
                    && self.cancelled == 0
                    && self.left == self.requested
                    && self.trades.is_empty()
                    && self.completion_at.is_none()),
            "invalid provisional sandbox order notification"
        );
        let mut seen = HashSet::new();
        let mut units = 0_i64;

        for trade in &self.trades {
            id(&trade.trade_id)?;
            anyhow::ensure!(
                seen.insert(&trade.trade_id),
                "duplicate private state trade ID"
            );
            anyhow::ensure!(
                trade.quantity > 0,
                "non-positive private state trade quantity"
            );
            anyhow::ensure!(
                !trade.execution_at.is_zero(),
                "missing private state trade time"
            );
            anyhow::ensure!(
                self.created_at.is_none_or(|at| {
                    self.trade_follows_creation(trade.execution_at, at)
                        || (for_journal
                            && self.order_type == 1
                            && matches!(self.time_in_force, 1..=3)
                            && self.status == BrokerOrderStatus::Filled
                            && self.request_id.is_some()
                            && self.trades.len() == 1
                            && crate::orders::broker_timestamp_since_intent(trade.execution_at, at))
                }),
                "private state trade precedes order creation",
            );
            anyhow::ensure!(
                trade.execution_at <= self.received_at,
                "private state trade follows receipt",
            );
            anyhow::ensure!(
                i64::try_from(trade.quote_nanos / 1_000_000_000).is_ok(),
                "private state trade quote out of range",
            );
            units = units
                .checked_add(trade.quantity)
                .context("private trade quantity overflow")?;
        }
        anyhow::ensure!(
            units
                <= self
                    .executed
                    .checked_mul(i64::from(self.lot_size))
                    .context("executed units overflow")?,
            "private trades exceed executed native units"
        );
        Ok(())
    }

    pub(crate) fn matches_order(&self, order: &PreparedOrder) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.account == order.account()
                && self.instrument_uid == order.uid()
                && self.side == order.side()
                && self.requested == order.lots()
                && order.native_units(1)? == i64::from(self.lot_size)
                && self
                    .created_at
                    .is_none_or(|at| crate::orders::broker_timestamp_since_intent(
                        at,
                        order.prepared_at()
                    )),
            "private state conflicts with order intent"
        );
        anyhow::ensure!(
            self.request_id
                .as_ref()
                .is_none_or(|id| id == &order.request_id().to_string()),
            "private request identity mismatch"
        );
        anyhow::ensure!(
            self.trades
                .iter()
                .all(|trade| crate::orders::broker_timestamp_since_intent(
                    trade.execution_at,
                    order.prepared_at()
                )),
            "private state execution predates sandbox intent window"
        );
        let (kind, tif) = match order.instruction() {
            OrderInstruction::Market => (2, 0),
            OrderInstruction::LimitDay => (1, 1),
            OrderInstruction::LimitIoc => (1, 2),
            OrderInstruction::LimitFok => (1, 3),
        };
        anyhow::ensure!(
            self.order_type == kind
                && (self.time_in_force == tif
                    || (matches!(
                        order.instruction(),
                        OrderInstruction::Market | OrderInstruction::LimitDay
                    ) && self.time_in_force <= 1)),
            "private order instruction mismatch"
        );
        Ok(())
    }

    pub(crate) fn creation_matches(
        &self,
        prior: &Self,
        broker_order_date: Option<UnixNanos>,
    ) -> bool {
        self.created_at
            .zip(prior.created_at)
            .is_none_or(|(a, b)| a == b)
            || (self.status == BrokerOrderStatus::Cancelled
                && self.request_id.is_some()
                && self.request_id == prior.request_id
                && broker_order_date.is_some()
                && self.created_at == broker_order_date)
    }

    pub(crate) fn follows(
        &self,
        prior: &Self,
        broker_order_date: Option<UnixNanos>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.account == prior.account
                && self.venue_order_id == prior.venue_order_id
                && self.instrument_uid == prior.instrument_uid
                && self.side == prior.side
                && self.requested == prior.requested
                && self.lot_size == prior.lot_size
                && self.order_type == prior.order_type,
            "private cumulative order scope changed"
        );
        anyhow::ensure!(
            self.time_in_force == prior.time_in_force,
            "private order time in force changed"
        );
        anyhow::ensure!(
            self.creation_matches(prior, broker_order_date),
            "private order creation time changed"
        );
        anyhow::ensure!(
            self.received_at >= prior.received_at
                && self.executed >= prior.executed
                && self.cancelled >= prior.cancelled,
            "private cumulative order state regressed"
        );
        anyhow::ensure!(
            prior.request_id.is_none()
                || self.request_id.is_none()
                || self.request_id == prior.request_id,
            "private request identity changed"
        );
        anyhow::ensure!(
            !prior.status.is_terminal()
                || (self.status == prior.status && self.executed == prior.executed),
            "private terminal state changed"
        );

        if let Some(created) = prior.created_at {
            anyhow::ensure!(
                self.trades
                    .iter()
                    .all(|trade| self.trade_follows_creation(trade.execution_at, created))
                    && self.completion_at.is_none_or(|at| at >= created),
                "private update predates known order creation"
            );
        }
        anyhow::ensure!(
            prior.completion_at.is_none()
                || self.completion_at.is_none()
                || self.completion_at == prior.completion_at,
            "private completion timestamp changed"
        );
        Ok(())
    }
}

// A state can carry trade times without a completion timestamp. Wait for
// the latest event once, within the same bound as the stream heartbeat.
// Validation still compares the original broker clocks against each other.
async fn state_receipt_time(row: &wire::OrderState) -> anyhow::Result<UnixNanos> {
    let mut latest = UnixNanos::default();
    for time in row
        .created_at
        .into_iter()
        .chain(row.completion_time)
        .chain(row.trades.iter().filter_map(|trade| trade.time))
    {
        latest = latest.max(timestamp(time)?);
    }
    crate::common::receipt_time(latest).await
}

fn decode_state(
    row: wire::OrderState,
    gate: &Gate,
    received: UnixNanos,
    validate: fn(&PrivateOrderState) -> anyhow::Result<()>,
) -> anyhow::Result<PrivateOrderState> {
    anyhow::ensure!(
        row.account_id == gate.account,
        "private order account mismatch"
    );
    let status = match row.status {
        1 => BrokerOrderStatus::Filled,
        2 => BrokerOrderStatus::Rejected,
        3 => BrokerOrderStatus::Cancelled,
        4 => BrokerOrderStatus::New,
        5 => BrokerOrderStatus::Partial,
        _ => anyhow::bail!("unknown private order status"),
    };
    let side = match row.direction {
        1 => OrderSide::Buy,
        2 => OrderSide::Sell,
        _ => anyhow::bail!("unknown private side"),
    };
    let mut trades = Vec::with_capacity(row.trades.len());
    for trade in row.trades {
        let q = trade.price.context("missing private trade price")?;
        anyhow::ensure!(
            (-999_999_999..=999_999_999).contains(&q.nano)
                && (q.units == 0 || q.nano == 0 || (q.units > 0) == (q.nano > 0)),
            "invalid private quotation"
        );
        trades.push(PrivateTrade {
            trade_id: trade.trade_id,
            quantity: trade.quantity,
            quote_nanos: i128::from(q.units) * 1_000_000_000 + i128::from(q.nano),
            execution_at: timestamp(trade.time.context("missing execution time")?)?,
        });
    }
    // The sandbox emits a sparse NEW acknowledgement with a transient
    // order ID, then a NEW with the exchange ID and the remaining lots.
    let provisional = status == BrokerOrderStatus::New
        && row.request_id.is_some()
        && row.left.is_none()
        && row.completion_time.is_none();
    let remaining = row
        .requested
        .checked_sub(row.executed)
        .context("invalid private order quantities")?;
    let cancelled = row.cancelled.unwrap_or_else(|| {
        if status == BrokerOrderStatus::Cancelled {
            remaining
        } else {
            0
        }
    });
    let left = row.left.unwrap_or_else(|| {
        if status.is_terminal() {
            0
        } else {
            remaining.saturating_sub(cancelled)
        }
    });
    let state = PrivateOrderState {
        session: gate.session,
        ordinal: gate.ordinal,
        stream_id: gate
            .stream_id
            .clone()
            .context("private state before acknowledgement")?,
        account: row.account_id,
        venue_order_id: row.order_id,
        request_id: row.request_id,
        instrument_uid: row.instrument_uid,
        side,
        status,
        order_type: row.order_type,
        time_in_force: row.time_in_force,
        lot_size: row.lot_size,
        requested: row.requested,
        executed: row.executed,
        left,
        cancelled,
        created_at: row.created_at.map(timestamp).transpose()?,
        completion_at: row.completion_time.map(timestamp).transpose()?,
        received_at: received,
        trades,
        provisional,
    };
    validate(&state)?;
    Ok(state)
}

/// Single-use private `OrderStateStream`. No automatic status publication.
pub struct PrivateOrderStream {
    stream: Streaming<wire::StateResponse>,
    gate: Gate,
}
impl Debug for PrivateOrderStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(PrivateOrderStream))
            .field("failed", &self.gate.failed)
            .finish_non_exhaustive()
    }
}
impl PrivateOrderStream {
    pub(crate) fn session(&self) -> UUID4 {
        self.gate.session
    }

    pub(crate) async fn connect(
        environment: Environment,
        account: String,
        token: SecretString,
        timeout_secs: u64,
    ) -> anyhow::Result<Self> {
        segment(&account)?;
        anyhow::ensure!(
            (1..=120).contains(&timeout_secs),
            "invalid connection timeout"
        );
        let stream = open_rpc_stream(
            environment,
            token,
            wire::Request {
                accounts: vec![account.clone()],
                ping_delay_ms: Some(5000),
            },
            Duration::from_secs(timeout_secs),
            StreamRpc::PrivateOrders,
        )
        .await?;
        Ok(Self {
            stream,
            gate: Gate::new(account),
        })
    }
    pub(crate) fn invalidate(&mut self) {
        self.gate.failed = true;
        self.gate.stream_id = None;
    }
    pub(crate) async fn acknowledge(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.gate.failed && self.gate.stream_id.is_none(),
            "invalid acknowledgement state"
        );
        let result = async {
            let response = tokio::time::timeout(Duration::from_secs(15), self.stream.message())
                .await
                .context(crate::grpc::Interrupted)
                .context("private order acknowledgement timeout")?
                .map_err(|status| crate::grpc::stream_error(&status))?
                .context(crate::grpc::Interrupted)
                .context("private order stream ended before acknowledgement")?;
            anyhow::ensure!(
                response.ack.is_some() && response.state.is_none() && response.ping.is_none(),
                "first private order response is not acknowledgement"
            );
            self.gate.accept(
                wire::Response {
                    trades: None,
                    ping: None,
                    ack: response.ack,
                },
                get_atomic_clock_realtime().get_time_ns(),
            )?;
            anyhow::ensure!(
                self.gate.stream_id.is_some(),
                "private order acknowledgement missing"
            );
            Ok(())
        }
        .await;

        if result.is_err() {
            self.invalidate();
        }
        result
    }

    /// Read one cumulative state, validating acknowledgement and heartbeat.
    /// Dropping a pending read requires discarding the session.
    pub async fn next_state(&mut self) -> anyhow::Result<PrivateOrderState> {
        self.read_state(PrivateOrderState::validate).await
    }

    pub(crate) async fn next_journal_state(&mut self) -> anyhow::Result<PrivateOrderState> {
        self.read_state(PrivateOrderState::validate_journal_candidate)
            .await
    }

    async fn read_state(
        &mut self,
        validate: fn(&PrivateOrderState) -> anyhow::Result<()>,
    ) -> anyhow::Result<PrivateOrderState> {
        anyhow::ensure!(!self.gate.failed, "private order session invalidated");
        let result = async {
            loop {
                let r = tokio::time::timeout(Duration::from_secs(15), self.stream.message())
                    .await
                    .context("private order heartbeat timeout")?
                    .map_err(|s| anyhow::anyhow!("private order stream error: {:?}", s.code()))?
                    .context("private order stream ended")?;
                anyhow::ensure!(
                    usize::from(r.state.is_some())
                        + usize::from(r.ack.is_some())
                        + usize::from(r.ping.is_some())
                        == 1,
                    "unexpected private order payload"
                );

                if let Some(row) = r.state {
                    let received = state_receipt_time(&row).await?;
                    self.gate.ordinal = self
                        .gate
                        .ordinal
                        .checked_add(1)
                        .context("ordinal overflow")?;
                    return decode_state(row, &self.gate, received, validate);
                }
                let received = stream_init_time(r.ping.as_ref().and_then(|ping| ping.time)).await?;
                self.gate.accept(
                    wire::Response {
                        trades: None,
                        ping: r.ping,
                        ack: r.ack,
                    },
                    received,
                )?;
            }
        }
        .await;

        if result.is_err() {
            self.invalidate();
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;
    fn ts(n: i64) -> prost_types::Timestamp {
        prost_types::Timestamp {
            seconds: n,
            nanos: 0,
        }
    }
    fn ack() -> wire::Response {
        wire::Response {
            ack: Some(wire::Ack {
                status: 1,
                stream_id: "stream".into(),
                accounts: vec!["a".into()],
            }),
            ..Default::default()
        }
    }
    fn trades() -> wire::Response {
        wire::Response {
            trades: Some(wire::OrderTrades {
                order_id: "order".into(),
                created_at: Some(ts(11)),
                direction: 1,
                account_id: "a".into(),
                instrument_uid: "uid".into(),
                trades: vec![wire::Trade {
                    time: Some(ts(10)),
                    price: Some(wire::Quotation {
                        units: 100,
                        nano: 250_000_000,
                    }),
                    quantity: 3,
                    trade_id: "trade".into(),
                }],
            }),
            ..Default::default()
        }
    }
    #[rstest::rstest]
    fn scoped_ack_and_exact_native_quantity() {
        let now = 12_000_000_000_u64.into();
        let mut gate = Gate::new("a".into());
        assert!(gate.accept(trades(), now).is_err());
        let mut gate = Gate::new("a".into());
        gate.accept(ack(), now).unwrap();
        let batch = gate.accept(trades(), now).unwrap().unwrap();
        assert_eq!(batch.trades[0].quantity, 3);
        assert_eq!(batch.trades[0].quote_nanos, 100_250_000_000);
        assert_eq!(batch.ordinal, 2);
        let mut wrong = trades();
        wrong.trades.as_mut().unwrap().account_id = "other".into();
        assert!(gate.accept(wrong, now).is_err());
        assert!(gate.accept(trades(), now).is_err());
    }
    #[rstest::rstest]
    fn first_trade_heartbeat_requires_an_account_scoped_order_stream() {
        let now = 12_000_000_000_u64.into();
        let heartbeat = || wire::Ping {
            stream_id: "trade-stream".into(),
            time: Some(ts(11)),
        };
        let mut orders = Gate::new("a".into());
        let mut private = Gate::new("a".into());
        assert!(
            private
                .accept_first_heartbeat(heartbeat(), &orders, now)
                .is_err()
        );
        orders.accept(ack(), now).unwrap();
        let mut wrong = Gate::new("other".into());
        assert!(
            wrong
                .accept_first_heartbeat(heartbeat(), &orders, now)
                .is_err()
        );
        private
            .accept_first_heartbeat(heartbeat(), &orders, now)
            .unwrap();
        assert!(private.accept(trades(), now).unwrap().is_some());
    }

    #[rstest::rstest]
    fn private_state_preserves_separate_creation_and_completion_clocks() {
        let mut gate = Gate::new("a".into());
        let now = 13_000_000_000_u64.into();
        gate.accept(ack(), now).unwrap();
        let row = wire::OrderState {
            order_id: "venue".into(),
            request_id: Some("request".into()),
            created_at: Some(ts(10)),
            status: 1,
            lot_size: 10,
            direction: 1,
            time_in_force: 1,
            order_type: 1,
            account_id: "a".into(),
            requested: 2,
            executed: 2,
            left: None,
            cancelled: None,
            completion_time: Some(ts(12)),
            instrument_uid: "uid".into(),
            trades: vec![wire::Trade {
                time: Some(ts(12)),
                price: Some(wire::Quotation {
                    units: 100,
                    nano: 0,
                }),
                quantity: 20,
                trade_id: "trade".into(),
            }],
        };
        let state = decode_state(row.clone(), &gate, now, PrivateOrderState::validate).unwrap();
        assert_eq!(state.created_at, Some(10_000_000_000_u64.into()));
        assert_eq!(state.completion_at.unwrap().as_u64(), 12_000_000_000);
        assert_eq!(state.trades[0].quantity, 20);
        let mut sparse = row.clone();
        sparse.created_at = None;
        let sparse = decode_state(sparse, &gate, now, PrivateOrderState::validate).unwrap();
        assert_eq!(sparse.created_at, None);
        assert!(sparse.follows(&state, None).is_ok());
        let mut wrong = row;
        wrong.left = Some(1);
        assert!(decode_state(wrong, &gate, now, PrivateOrderState::validate).is_err());
    }

    #[rstest::rstest]
    #[case(2, 19, true)]
    #[case(2, 9, false)]
    #[case(1, 19, false)]
    #[case(1, 9, false)]
    #[case(1, 24, false)]
    #[case(2, 24, false)]
    fn sandbox_market_trade_time_has_bounded_exchange_lag(
        #[case] order_type: i32,
        #[case] trade_time: i64,
        #[case] expected: bool,
        #[values(1, 2, 3)] tif: i32,
    ) {
        let mut gate = Gate::new("a".into());
        let received = 23_000_000_000_u64.into();
        gate.accept(ack(), received).unwrap();
        let row = wire::OrderState {
            order_id: "venue".into(),
            request_id: Some("request".into()),
            created_at: Some(ts(20)),
            status: 1,
            lot_size: 1,
            direction: 1,
            time_in_force: tif,
            order_type,
            account_id: "a".into(),
            requested: 1,
            executed: 1,
            left: Some(0),
            cancelled: Some(0),
            completion_time: Some(ts(21)),
            instrument_uid: "uid".into(),
            trades: vec![wire::Trade {
                time: Some(ts(trade_time)),
                price: Some(wire::Quotation {
                    units: 215,
                    nano: 220_000_000,
                }),
                quantity: 1,
                trade_id: "trade".into(),
            }],
        };
        let candidate = decode_state(
            row.clone(),
            &gate,
            received,
            PrivateOrderState::validate_journal_candidate,
        );
        assert_eq!(
            candidate.is_ok(),
            expected || (order_type == 1 && trade_time == 19)
        );
        let state = decode_state(row, &gate, received, PrivateOrderState::validate);
        assert_eq!(state.is_ok(), expected);
    }

    #[rstest::rstest]
    fn request_uses_account_and_pinned_heartbeat_field() {
        assert_eq!(
            wire::Request {
                accounts: vec!["a".into()],
                ping_delay_ms: Some(5000)
            }
            .encode_to_vec(),
            vec![0x0a, 1, b'a', 0x78, 0x88, 0x27]
        );
    }

    #[tokio::test]
    async fn private_state_waits_for_the_latest_bounded_broker_clock() {
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let at = |ns: u64| prost_types::Timestamp {
            seconds: i64::try_from(ns / 1_000_000_000).unwrap(),
            nanos: i32::try_from(ns % 1_000_000_000).unwrap(),
        };
        let mut row = wire::OrderState {
            created_at: Some(at(now)),
            trades: vec![wire::Trade {
                time: Some(at(now + 5_000_000)),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(state_receipt_time(&row).await.unwrap().as_u64() >= now + 5_000_000);
        row.completion_time = Some(at(now + 60_000_000_000));
        assert!(state_receipt_time(&row).await.is_err());
        row.completion_time = None;
        row.created_at = Some(at(now + 60_000_000_000));
        assert!(state_receipt_time(&row).await.is_err());
    }

    #[tokio::test]
    async fn private_heartbeat_waits_for_local_time_and_rejects_excessive_lead() {
        let now = get_atomic_clock_realtime().get_time_ns().as_u64();
        let ping_at = |ns: u64| wire::Ping {
            time: Some(prost_types::Timestamp {
                seconds: i64::try_from(ns / 1_000_000_000).unwrap(),
                nanos: i32::try_from(ns % 1_000_000_000).unwrap(),
            }),
            stream_id: "trades".into(),
        };
        let mut orders = Gate::new("a".into());
        orders.accept(ack(), now.into()).unwrap();
        let mut trades = Gate::new("a".into());
        let ping = ping_at(now + 5_000_000);
        let received = stream_init_time(ping.time).await.unwrap();
        assert!(received.as_u64() >= now + 5_000_000);
        trades
            .accept_first_heartbeat(ping, &orders, received)
            .unwrap();
        let future = ping_at(now + 60_000_000_000);
        assert!(stream_init_time(future.time).await.is_err());
        assert!(
            trades
                .accept(
                    wire::Response {
                        ping: Some(future),
                        ..Default::default()
                    },
                    received
                )
                .is_err()
        );
        assert!(trades.failed);
    }
}

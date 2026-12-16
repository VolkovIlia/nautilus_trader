//! Private financial observations, not cash or position adoption authority.
//! Pinned RussianInvestments/investAPI 3eaf23a25f598fe483c913184acdbd9132bc68d2.
//! Initial positions, incremental positions and portfolio valuations remain
//! distinct payloads. An absent amount never becomes an observed zero.

use std::{
    collections::HashSet,
    fmt::{Debug, Display},
    time::Duration,
};

use anyhow::Context;
use nautilus_core::{
    UUID4, UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime,
};
use nautilus_model::{financial::ExactMoney, types::Currency};
use serde::{Deserialize, Serialize};
use tonic::Streaming;

use crate::{
    common::segment,
    grpc::{StreamRpc, open_rpc_stream, stream_init_time, timestamp},
    tbank::Environment,
};

mod wire {
    use prost::Message;
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct PingSettings {
        #[prost(int32, optional, tag = "15")]
        pub(super) delay: Option<i32>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Request {
        #[prost(string, repeated, tag = "1")]
        pub(super) accounts: Vec<String>,
        #[prost(bool, tag = "3")]
        pub(super) initial: bool,
        #[prost(message, optional, tag = "15")]
        pub(super) ping: Option<PingSettings>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Member {
        #[prost(string, tag = "1")]
        pub(super) account: String,
        #[prost(int32, tag = "6")]
        pub(super) status: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Ack {
        #[prost(message, repeated, tag = "1")]
        pub(super) accounts: Vec<Member>,
        #[prost(string, tag = "8")]
        pub(super) stream: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Ping {
        #[prost(message, optional, tag = "1")]
        pub(super) time: Option<prost_types::Timestamp>,
        #[prost(string, tag = "2")]
        pub(super) stream: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Money {
        #[prost(string, tag = "1")]
        pub(super) currency: String,
        #[prost(int64, tag = "2")]
        pub(super) units: i64,
        #[prost(int32, tag = "3")]
        pub(super) nano: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Quote {
        #[prost(int64, tag = "1")]
        pub(super) units: i64,
        #[prost(int32, tag = "2")]
        pub(super) nano: i32,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Wallet {
        #[prost(message, optional, tag = "1")]
        pub(super) available: Option<Money>,
        #[prost(message, optional, tag = "2")]
        pub(super) blocked: Option<Money>,
    }
    // Securities and futures share these wire fields. Options do not.
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Holding {
        #[prost(int64, tag = "2")]
        pub(super) blocked: i64,
        #[prost(int64, tag = "3")]
        pub(super) balance: i64,
        #[prost(string, tag = "4")]
        pub(super) position: String,
        #[prost(string, tag = "5")]
        pub(super) instrument: String,
        #[prost(bool, tag = "11")]
        pub(super) exchange_blocked: bool,
        #[prost(string, tag = "16")]
        pub(super) instrument_type: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct OptionHolding {
        #[prost(string, tag = "1")]
        pub(super) position: String,
        #[prost(string, tag = "2")]
        pub(super) instrument: String,
        #[prost(int64, tag = "11")]
        pub(super) blocked: i64,
        #[prost(int64, tag = "21")]
        pub(super) balance: i64,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Initial {
        #[prost(message, repeated, tag = "1")]
        pub(super) money: Vec<Money>,
        #[prost(message, repeated, tag = "2")]
        pub(super) blocked: Vec<Money>,
        #[prost(message, repeated, tag = "3")]
        pub(super) securities: Vec<Holding>,
        #[prost(bool, tag = "4")]
        pub(super) loading: bool,
        #[prost(message, repeated, tag = "5")]
        pub(super) futures: Vec<Holding>,
        #[prost(message, repeated, tag = "6")]
        pub(super) options: Vec<OptionHolding>,
        #[prost(string, tag = "15")]
        pub(super) account: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Update {
        #[prost(string, tag = "1")]
        pub(super) account: String,
        #[prost(message, repeated, tag = "2")]
        pub(super) money: Vec<Wallet>,
        #[prost(message, repeated, tag = "3")]
        pub(super) securities: Vec<Holding>,
        #[prost(message, repeated, tag = "4")]
        pub(super) futures: Vec<Holding>,
        #[prost(message, repeated, tag = "5")]
        pub(super) options: Vec<OptionHolding>,
        #[prost(message, optional, tag = "6")]
        pub(super) date: Option<prost_types::Timestamp>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct PortfolioRow {
        #[prost(string, tag = "2")]
        pub(super) instrument_type: String,
        #[prost(message, optional, tag = "3")]
        pub(super) quantity: Option<Quote>,
        #[prost(bool, tag = "21")]
        pub(super) blocked: bool,
        #[prost(message, optional, tag = "22")]
        pub(super) blocked_lots: Option<Quote>,
        #[prost(string, tag = "24")]
        pub(super) position: String,
        #[prost(string, tag = "25")]
        pub(super) instrument: String,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct VirtualRow {}
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct Portfolio {
        #[prost(message, repeated, tag = "7")]
        pub(super) positions: Vec<PortfolioRow>,
        #[prost(string, tag = "8")]
        pub(super) account: String,
        #[prost(message, optional, tag = "11")]
        pub(super) total: Option<Money>,
        #[prost(message, repeated, tag = "12")]
        pub(super) virtual_positions: Vec<VirtualRow>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct PositionsResponse {
        #[prost(message, optional, tag = "1")]
        pub(super) ack: Option<Ack>,
        #[prost(message, optional, tag = "2")]
        pub(super) update: Option<Update>,
        #[prost(message, optional, tag = "3")]
        pub(super) ping: Option<Ping>,
        #[prost(message, optional, tag = "5")]
        pub(super) initial: Option<Initial>,
    }
    #[derive(Clone, PartialEq, Message)]
    pub(super) struct PortfolioResponse {
        #[prost(message, optional, tag = "1")]
        pub(super) ack: Option<Ack>,
        #[prost(message, optional, tag = "2")]
        pub(super) portfolio: Option<Portfolio>,
        #[prost(message, optional, tag = "3")]
        pub(super) ping: Option<Ping>,
    }
}

fn identity(s: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !s.is_empty() && s.len() <= 128 && s.trim() == s && !s.chars().any(char::is_control),
        "invalid financial stream identity"
    );
    Ok(())
}
fn nanos(units: i64, nano: i32) -> anyhow::Result<i128> {
    anyhow::ensure!(
        (-999_999_999..=999_999_999).contains(&nano)
            && (units == 0 || nano == 0 || (units > 0) == (nano > 0)),
        "invalid financial quotation"
    );
    Ok(i128::from(units) * 1_000_000_000 + i128::from(nano))
}
fn money(m: &wire::Money) -> anyhow::Result<ExactMoney> {
    Ok(ExactMoney {
        currency: m.currency.to_ascii_uppercase().parse::<Currency>()?,
        amount_nanos: nanos(m.units, m.nano)?,
    })
}
fn monies(rows: &[wire::Money]) -> anyhow::Result<Vec<ExactMoney>> {
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        let m = money(row)?;
        anyhow::ensure!(
            seen.insert(m.currency),
            "duplicate financial stream currency"
        );
        out.push(m);
    }
    out.sort_unstable_by(|a, b| a.currency.code.as_str().cmp(b.currency.code.as_str()));
    Ok(out)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HoldingKind {
    Security,
    Future,
    Option,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamHolding {
    pub kind: HoldingKind,
    pub instrument: String,
    pub position: String,
    pub instrument_type: String,
    pub balance: i64,
    pub blocked: i64,
    pub exchange_blocked: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamWallet {
    pub available: ExactMoney,
    pub blocked: ExactMoney,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamPortfolioRow {
    pub instrument: String,
    pub position: String,
    pub instrument_type: String,
    pub quantity_nanos: i128,
    pub blocked: bool,
    pub blocked_lots_nanos: Option<i128>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FinancialPayload {
    Initial {
        money: Vec<ExactMoney>,
        blocked: Vec<ExactMoney>,
        holdings: Vec<StreamHolding>,
        loading: bool,
    },
    Update {
        wallets: Vec<StreamWallet>,
        holdings: Vec<StreamHolding>,
        effective_at: UnixNanos,
    },
    Portfolio {
        rows: Vec<StreamPortfolioRow>,
        total: Option<ExactMoney>,
        virtual_count: usize,
    },
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FinancialObservation {
    pub session: UUID4,
    pub ordinal: u64,
    pub stream_id: String,
    pub account: String,
    pub received_at: UnixNanos,
    pub payload: FinancialPayload,
}
fn holdings(
    securities: Vec<wire::Holding>,
    futures: Vec<wire::Holding>,
    options: Vec<wire::OptionHolding>,
) -> anyhow::Result<Vec<StreamHolding>> {
    let mut out = Vec::new();

    for (kind, rows) in [
        (HoldingKind::Security, securities),
        (HoldingKind::Future, futures),
    ] {
        for row in rows {
            out.push(StreamHolding {
                kind,
                instrument: row.instrument,
                position: row.position,
                instrument_type: row.instrument_type,
                balance: row.balance,
                blocked: row.blocked,
                exchange_blocked: row.exchange_blocked,
            });
        }
    }

    for row in options {
        out.push(StreamHolding {
            kind: HoldingKind::Option,
            instrument: row.instrument,
            position: row.position,
            instrument_type: "option".into(),
            balance: row.balance,
            blocked: row.blocked,
            exchange_blocked: false,
        });
    }
    validate_holdings(&out)?;
    out.sort_unstable_by(|a, b| a.instrument.cmp(&b.instrument));
    Ok(out)
}
fn validate_holdings(rows: &[StreamHolding]) -> anyhow::Result<()> {
    let (mut uids, mut positions) = (HashSet::new(), HashSet::new());

    for h in rows {
        identity(&h.instrument)?;
        identity(&h.position)?;
        anyhow::ensure!(
            uids.insert(&h.instrument)
                && positions.insert(&h.position)
                && h.blocked >= 0
                && h.balance.checked_add(h.blocked).is_some(),
            "invalid financial holding"
        );
    }
    Ok(())
}
fn validate_money(rows: &[ExactMoney], nonnegative: bool) -> anyhow::Result<()> {
    let mut seen = HashSet::new();

    for row in rows {
        anyhow::ensure!(
            seen.insert(row.currency) && (!nonnegative || row.amount_nanos >= 0),
            "duplicate or invalid financial amount"
        );
    }
    Ok(())
}
impl FinancialObservation {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        identity(&self.account)?;
        identity(&self.stream_id)?;
        anyhow::ensure!(
            self.ordinal > 0 && self.received_at.as_u64() > 0,
            "invalid financial observation clock"
        );

        match &self.payload {
            FinancialPayload::Initial {
                money,
                blocked,
                holdings,
                ..
            } => {
                validate_money(money, false)?;
                validate_money(blocked, true)?;
                validate_holdings(holdings)?;
            }
            FinancialPayload::Update {
                wallets,
                holdings,
                effective_at,
            } => {
                anyhow::ensure!(
                    effective_at.as_u64() > 0 && *effective_at <= self.received_at,
                    "invalid position update clock"
                );
                let mut seen = HashSet::new();

                for w in wallets {
                    anyhow::ensure!(
                        w.available.currency == w.blocked.currency
                            && seen.insert(w.available.currency)
                            && w.blocked.amount_nanos >= 0,
                        "invalid available/blocked wallet"
                    );
                }
                validate_holdings(holdings)?;
            }
            FinancialPayload::Portfolio { rows, .. } => {
                let (mut uids, mut positions) = (HashSet::new(), HashSet::new());

                for row in rows {
                    identity(&row.instrument)?;
                    identity(&row.position)?;
                    identity(&row.instrument_type)?;
                    anyhow::ensure!(
                        uids.insert(&row.instrument)
                            && positions.insert(&row.position)
                            && row.blocked_lots_nanos.is_none_or(|n| n >= 0),
                        "invalid portfolio row"
                    );
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Gate {
    account: String,
    session: UUID4,
    stream: Option<String>,
    ordinal: u64,
    failed: bool,
}
impl Gate {
    fn new(account: String) -> Self {
        Self {
            account,
            session: UUID4::new(),
            stream: None,
            ordinal: 0,
            failed: false,
        }
    }
    fn tick(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(!self.failed, "financial session invalidated");
        self.ordinal = self
            .ordinal
            .checked_add(1)
            .context("financial ordinal overflow")?;
        Ok(())
    }
    fn ack(&mut self, ack: wire::Ack) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.stream.is_none()
                && ack.accounts.len() == 1
                && ack.accounts[0].account == self.account
                && ack.accounts[0].status == 1,
            "financial subscription refused or account mismatch"
        );
        identity(&ack.stream)?;
        self.stream = Some(ack.stream);
        Ok(())
    }
    fn ping(&self, ping: &wire::Ping, received: UnixNanos) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.stream.as_ref() == Some(&ping.stream),
            "financial heartbeat identity mismatch"
        );
        let at = timestamp(ping.time.context("missing financial heartbeat clock")?)?;
        anyhow::ensure!(
            at.as_u64() > 0 && at <= received,
            "invalid financial heartbeat clock"
        );
        Ok(())
    }
    fn observation(
        &self,
        account: String,
        payload: FinancialPayload,
        received_at: UnixNanos,
    ) -> anyhow::Result<FinancialObservation> {
        anyhow::ensure!(account == self.account, "financial stream account mismatch");
        let result = FinancialObservation {
            session: self.session,
            ordinal: self.ordinal,
            stream_id: self
                .stream
                .clone()
                .context("financial payload before ACK")?,
            account,
            received_at,
            payload,
        };
        result.validate()?;
        Ok(result)
    }
    fn positions(
        &mut self,
        r: wire::PositionsResponse,
        received: UnixNanos,
    ) -> anyhow::Result<Option<FinancialObservation>> {
        self.tick()?;
        anyhow::ensure!(
            usize::from(r.ack.is_some())
                + usize::from(r.ping.is_some())
                + usize::from(r.initial.is_some())
                + usize::from(r.update.is_some())
                == 1,
            "invalid positions payload"
        );

        if let Some(ack) = r.ack {
            self.ack(ack)?;
            return Ok(None);
        }

        if let Some(ping) = r.ping {
            self.ping(&ping, received)?;
            return Ok(None);
        }

        if let Some(row) = r.initial {
            // The pinned contract has account_id; some implementations omit
            // it. Refuse that ambiguity rather than assign ownership.
            let payload = FinancialPayload::Initial {
                money: monies(&row.money)?,
                blocked: monies(&row.blocked)?,
                holdings: holdings(row.securities, row.futures, row.options)?,
                loading: row.loading,
            };
            return self.observation(row.account, payload, received).map(Some);
        }
        let row = r.update.context("missing positions update")?;
        let mut wallets = Vec::with_capacity(row.money.len());
        for w in row.money {
            wallets.push(StreamWallet {
                available: money(&w.available.context("missing available amount")?)?,
                blocked: money(&w.blocked.context("missing blocked amount")?)?,
            });
        }
        wallets.sort_unstable_by(|a, b| {
            a.available
                .currency
                .code
                .as_str()
                .cmp(b.available.currency.code.as_str())
        });
        let payload = FinancialPayload::Update {
            wallets,
            holdings: holdings(row.securities, row.futures, row.options)?,
            effective_at: timestamp(row.date.context("missing positions operation clock")?)?,
        };
        self.observation(row.account, payload, received).map(Some)
    }
    fn portfolio(
        &mut self,
        r: wire::PortfolioResponse,
        received: UnixNanos,
    ) -> anyhow::Result<Option<FinancialObservation>> {
        self.tick()?;
        anyhow::ensure!(
            usize::from(r.ack.is_some())
                + usize::from(r.ping.is_some())
                + usize::from(r.portfolio.is_some())
                == 1,
            "invalid portfolio payload"
        );

        if let Some(ack) = r.ack {
            self.ack(ack)?;
            return Ok(None);
        }

        if let Some(ping) = r.ping {
            self.ping(&ping, received)?;
            return Ok(None);
        }
        let row = r.portfolio.context("missing portfolio payload")?;
        let mut rows = Vec::with_capacity(row.positions.len());
        for p in row.positions {
            let q = p.quantity.context("missing portfolio quantity")?;
            rows.push(StreamPortfolioRow {
                instrument: p.instrument,
                position: p.position,
                instrument_type: p.instrument_type,
                quantity_nanos: nanos(q.units, q.nano)?,
                blocked: p.blocked,
                blocked_lots_nanos: p.blocked_lots.map(|v| nanos(v.units, v.nano)).transpose()?,
            });
        }
        rows.sort_unstable_by(|a, b| a.instrument.cmp(&b.instrument));
        self.observation(
            row.account,
            FinancialPayload::Portfolio {
                rows,
                total: row.total.as_ref().map(money).transpose()?,
                virtual_count: row.virtual_positions.len(),
            },
            received,
        )
        .map(Some)
    }
}

const HEARTBEAT: Duration = Duration::from_secs(15);
async fn receive<T: 'static>(stream: &mut Streaming<T>) -> anyhow::Result<T> {
    tokio::time::timeout(HEARTBEAT, stream.message())
        .await
        .context(crate::grpc::Interrupted)
        .context("financial heartbeat timeout")?
        .map_err(|status| crate::grpc::stream_error(&status))?
        .context(crate::grpc::Interrupted)
        .context("financial stream ended")
}

#[derive(Debug)]
pub(crate) struct MissingInitialSnapshot;

impl Display for MissingInitialSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("acknowledged financial stream sent heartbeats without an initial snapshot")
    }
}

impl std::error::Error for MissingInitialSnapshot {}

/// Explicit single-use positions or portfolio stream. No automatic reconnect.
pub struct FinancialStream {
    positions: Option<Streaming<wire::PositionsResponse>>,
    portfolio: Option<Streaming<wire::PortfolioResponse>>,
    initial_snapshot_deadline: Option<tokio::time::Instant>,
    gate: Gate,
}
impl Debug for FinancialStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(FinancialStream))
            .field("failed", &self.gate.failed)
            .finish_non_exhaustive()
    }
}
impl FinancialStream {
    pub(crate) async fn connect(
        environment: Environment,
        account: String,
        token: SecretString,
        timeout_secs: u64,
        positions: bool,
    ) -> anyhow::Result<Self> {
        segment(&account)?;
        anyhow::ensure!(
            (1..=120).contains(&timeout_secs),
            "invalid financial stream timeout"
        );
        let req = wire::Request {
            accounts: vec![account.clone()],
            initial: positions,
            ping: Some(wire::PingSettings { delay: Some(5000) }),
        };
        let timeout = Duration::from_secs(timeout_secs);
        let (positions, portfolio) = if positions {
            (
                Some(
                    open_rpc_stream(
                        environment,
                        token,
                        req,
                        timeout,
                        StreamRpc::PrivatePositions,
                    )
                    .await?,
                ),
                None,
            )
        } else {
            (
                None,
                Some(
                    open_rpc_stream(
                        environment,
                        token,
                        req,
                        timeout,
                        StreamRpc::PrivatePortfolio,
                    )
                    .await?,
                ),
            )
        };
        Ok(Self {
            positions,
            portfolio,
            initial_snapshot_deadline: Some(tokio::time::Instant::now() + timeout),
            gate: Gate::new(account),
        })
    }
    // Reconnection must reproduce both original financial subscriptions.
    // The pair is indivisible even if only one reader was interrupted.
    pub(crate) async fn acknowledge_pair(
        positions: &mut Self,
        portfolio: &mut Self,
    ) -> anyhow::Result<(FinancialObservation, FinancialObservation)> {
        anyhow::ensure!(
            positions.positions.is_some()
                && portfolio.portfolio.is_some()
                && positions.gate.account == portfolio.gate.account
                && positions.session() != portfolio.session(),
            "invalid financial stream pair"
        );
        tokio::try_join!(positions.acknowledge(), portfolio.acknowledge())?;
        tokio::try_join!(positions.next_observation(), portfolio.next_observation())
    }

    pub(crate) fn session(&self) -> UUID4 {
        self.gate.session
    }
    pub(crate) fn invalidate(&mut self) {
        self.gate.failed = true;
        self.gate.stream = None;
    }
    pub(crate) async fn acknowledge(&mut self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.gate.stream.is_none() && !self.gate.failed,
            "invalid financial ACK state"
        );
        let result = async {
            if let Some(stream) = &mut self.positions {
                let r = receive(stream).await?;
                anyhow::ensure!(r.ack.is_some(), "first positions response must acknowledge");
                let _ = self
                    .gate
                    .positions(r, get_atomic_clock_realtime().get_time_ns())?;
            } else {
                let r =
                    receive(self.portfolio.as_mut().context("portfolio stream absent")?).await?;
                anyhow::ensure!(r.ack.is_some(), "first portfolio response must acknowledge");
                let _ = self
                    .gate
                    .portfolio(r, get_atomic_clock_realtime().get_time_ns())?;
            }
            anyhow::ensure!(
                self.gate.stream.is_some(),
                "financial acknowledgement missing"
            );
            Ok(())
        }
        .await;

        if result.is_err() {
            self.invalidate();
        }
        result
    }
    /// Read one normalized payload; heartbeats do not invent financial data.
    /// Dropping the pending read requires discarding the stream.
    pub async fn next_observation(&mut self) -> anyhow::Result<FinancialObservation> {
        anyhow::ensure!(!self.gate.failed, "financial stream invalidated");
        let result = if let Some(deadline) = self.initial_snapshot_deadline {
            match tokio::time::timeout_at(deadline, self.read_observation()).await {
                Ok(Ok(observation))
                    if matches!(
                        observation.payload,
                        FinancialPayload::Initial { .. } | FinancialPayload::Portfolio { .. }
                    ) =>
                {
                    self.initial_snapshot_deadline = None;
                    Ok(observation)
                }
                Ok(Ok(_)) => Err(anyhow::anyhow!(
                    "position update arrived before initial positions"
                )),
                Ok(Err(e)) => Err(e),
                Err(_) if self.gate.ordinal > 1 => Err(MissingInitialSnapshot.into()),
                Err(e) => Err(anyhow::Error::new(e)
                    .context(crate::grpc::Interrupted)
                    .context("initial financial snapshot timed out")),
            }
        } else {
            self.read_observation().await
        };

        if result.is_err() {
            self.invalidate();
        }
        result
    }

    async fn read_observation(&mut self) -> anyhow::Result<FinancialObservation> {
        loop {
            let observation = if let Some(stream) = &mut self.positions {
                let response = receive(stream).await?;
                let received =
                    stream_init_time(response.ping.as_ref().and_then(|ping| ping.time)).await?;
                self.gate.positions(response, received)?
            } else {
                let response =
                    receive(self.portfolio.as_mut().context("portfolio stream absent")?).await?;
                let received =
                    stream_init_time(response.ping.as_ref().and_then(|ping| ping.time)).await?;
                self.gate.portfolio(response, received)?
            };

            if let Some(observation) = observation {
                return Ok(observation);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;

    use super::*;

    fn frames<T: Message + Default + 'static>(messages: Vec<T>) -> Streaming<T> {
        use tonic::codec::{Codec, EncodeBody, ProstCodec};

        let mut codec = ProstCodec::<T, T>::default();
        let data = tonic::codegen::tokio_stream::iter(messages.into_iter().map(Ok));
        let body = EncodeBody::new_client(codec.encoder(), data, None, None);
        Streaming::new_request(codec.decoder(), body, None, None)
    }

    fn financial_readers(account: &str, with_snapshot: bool) -> (FinancialStream, FinancialStream) {
        let ack = |stream: &str| {
            Some(wire::Ack {
                accounts: vec![wire::Member {
                    account: "a".into(),
                    status: 1,
                }],
                stream: stream.into(),
            })
        };
        let positions = frames(vec![
            wire::PositionsResponse {
                ack: ack("positions"),
                ..Default::default()
            },
            wire::PositionsResponse {
                initial: Some(wire::Initial {
                    account: "a".into(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        ]);
        let mut messages = vec![wire::PortfolioResponse {
            ack: ack("portfolio"),
            ..Default::default()
        }];

        if with_snapshot {
            messages.push(wire::PortfolioResponse {
                portfolio: Some(wire::Portfolio {
                    account: account.into(),
                    ..Default::default()
                }),
                ..Default::default()
            });
        }
        let deadline = Some(tokio::time::Instant::now() + HEARTBEAT);
        (
            FinancialStream {
                positions: Some(positions),
                portfolio: None,
                initial_snapshot_deadline: deadline,
                gate: Gate::new("a".into()),
            },
            FinancialStream {
                positions: None,
                portfolio: Some(frames(messages)),
                initial_snapshot_deadline: deadline,
                gate: Gate::new("a".into()),
            },
        )
    }

    #[tokio::test]
    async fn financial_reconnect_requires_both_snapshots_for_the_same_account() {
        let (mut positions, mut portfolio) = financial_readers("a", true);
        let (left, right) = FinancialStream::acknowledge_pair(&mut positions, &mut portfolio)
            .await
            .unwrap();
        assert_eq!(left.session, positions.session());
        assert_eq!(right.session, portfolio.session());
        assert_ne!(left.session, right.session);
        assert!(matches!(left.payload, FinancialPayload::Initial { .. }));
        assert!(matches!(right.payload, FinancialPayload::Portfolio { .. }));

        for (account, snapshot) in [("a", false), ("other", true)] {
            let (mut positions, mut portfolio) = financial_readers(account, snapshot);
            assert!(
                FinancialStream::acknowledge_pair(&mut positions, &mut portfolio)
                    .await
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    fn positions_request_has_nested_heartbeat_and_initial_flag() {
        let r = wire::Request {
            accounts: vec!["a".into()],
            initial: true,
            ping: Some(wire::PingSettings { delay: Some(5000) }),
        };
        assert_eq!(
            r.encode_to_vec(),
            vec![10, 1, b'a', 24, 1, 122, 3, 120, 136, 39]
        );
    }
    #[rstest::rstest]
    fn initial_cash_and_incremental_wallets_are_not_interchangeable() {
        let mut gate = Gate::new("a".into());
        gate.ack(wire::Ack {
            accounts: vec![wire::Member {
                account: "a".into(),
                status: 1,
            }],
            stream: "s".into(),
        })
        .unwrap();
        let m = wire::Money {
            currency: "rub".into(),
            units: 100,
            nano: 1,
        };
        let r = wire::PositionsResponse {
            initial: Some(wire::Initial {
                account: "a".into(),
                money: vec![m.clone()],
                ..Default::default()
            }),
            ..Default::default()
        };
        let o = gate
            .positions(r, 20_000_000_000_u64.into())
            .unwrap()
            .unwrap();
        assert!(
            matches!(o.payload,FinancialPayload::Initial{money,..} if money[0].amount_nanos==100_000_000_001)
        );
        let r = wire::PositionsResponse {
            update: Some(wire::Update {
                account: "a".into(),
                money: vec![wire::Wallet {
                    available: Some(m),
                    blocked: None,
                }],
                date: Some(prost_types::Timestamp {
                    seconds: 19,
                    nanos: 0,
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(gate.positions(r, 20_000_000_000_u64.into()).is_err());
    }
}

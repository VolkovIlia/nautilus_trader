//! Own the private streams as one fail-closed observation generation.
//! No broker RPC is performed while waiting for the journal lock. Each reader
//! has a bounded persistence wait. Losing any required reader invalidates the generation.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_model::identifiers::AccountId;
use tokio_util::sync::CancellationToken;

use crate::{
    execution::SandboxOrderClient,
    financial_stream::FinancialStream,
    private_stream::{PrivateOrderStream, PrivateTradeStream},
    provider::VerifiedInstrument,
};

const MAX_PERSISTENCE_WAIT: Duration = Duration::from_secs(15);

#[derive(Debug, Default)]
struct HealthState {
    active: AtomicBool,
    reconciled: AtomicBool,
    pending: AtomicUsize,
}
#[derive(Clone, Debug, Default)]
pub(crate) struct PrivateHealth(Arc<HealthState>);
impl PrivateHealth {
    pub(crate) fn is_active(&self) -> bool {
        self.0.active.load(Ordering::Acquire)
    }

    pub(crate) fn is_healthy(&self) -> bool {
        self.is_active()
            && self.0.reconciled.load(Ordering::Acquire)
            && self.0.pending.load(Ordering::Acquire) == 0
    }
    pub(crate) fn clear(&self) {
        self.0.active.store(false, Ordering::Release);
        self.0.reconciled.store(false, Ordering::Release);
    }

    fn activate(&self, reconciled: bool) {
        self.0.reconciled.store(reconciled, Ordering::Release);
        self.0.active.store(true, Ordering::Release);
    }
    fn pending(&self) -> Pending {
        self.0.pending.fetch_add(1, Ordering::AcqRel);
        Pending(self.clone())
    }
}
struct Pending(PrivateHealth);
impl Drop for Pending {
    fn drop(&mut self) {
        self.0.0.pending.fetch_sub(1, Ordering::AcqRel);
    }
}

// Created before the task is submitted, so even an unpolled or aborted task
// invalidates its generation when its future is dropped.
struct Lease(PrivateHealth);
impl Drop for Lease {
    fn drop(&mut self) {
        self.0.clear();
    }
}

pub(crate) fn supervise(
    owner: Arc<tokio::sync::Mutex<SandboxOrderClient>>,
    mut trades: PrivateTradeStream,
    mut orders: PrivateOrderStream,
    financial_streams: Option<(FinancialStream, FinancialStream)>,
    health: PrivateHealth,
    cancel: CancellationToken,
    reconciled: bool,
) -> impl Future<Output = ()> + Send {
    health.activate(reconciled);
    let lease = Lease(health.clone());
    async move {
        let _lease = lease;
        let trade_owner = Arc::clone(&owner);
        let trade_health = health.clone();
        let trade_reader = async move {
            loop {
                let batch = trades.next_batch().await?;
                let _pending = trade_health.pending();
                let mut journal = tokio::time::timeout(MAX_PERSISTENCE_WAIT, trade_owner.lock())
                    .await
                    .context("private trade journal backpressure exceeded")?;
                journal.retain_private_trade(batch)?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let order_owner = Arc::clone(&owner);
        let order_health = health.clone();
        let order_reader = async move {
            loop {
                let state = orders.next_state().await?;
                let _pending = order_health.pending();
                let mut journal = tokio::time::timeout(MAX_PERSISTENCE_WAIT, order_owner.lock())
                    .await
                    .context("private order journal backpressure exceeded")?;
                journal.retain_private_order(state)?;
            }
            #[allow(unreachable_code)]
            Ok::<(), anyhow::Error>(())
        };
        let financial_reader = async {
            let Some((positions, portfolio)) = financial_streams else {
                return std::future::pending::<anyhow::Result<()>>().await;
            };
            tokio::select! {
                result = retain_financial(&owner, &health, positions) => result,
                result = retain_financial(&owner, &health, portfolio) => result,
            }
        };
        let result = tokio::select! {
            biased;
            ()=cancel.cancelled()=>return,
            result=trade_reader=>result,
            result=order_reader=>result,
            result=financial_reader=>result,
        };

        if let Err(e) = result {
            log::warn!("T-Bank private observation generation invalidated: {e:#}");
        }
    }
}

pub(crate) struct RestPrivateRecovery {
    pub owner: Arc<tokio::sync::Mutex<SandboxOrderClient>>,
    pub health: PrivateHealth,
    pub cancel: CancellationToken,
    pub account: AccountId,
    pub instruments: Vec<VerifiedInstrument>,
    pub max_age: u64,
    pub max_pages: usize,
}

impl RestPrivateRecovery {
    pub(crate) async fn run(self, trades: PrivateTradeStream, orders: PrivateOrderStream) {
        supervise(
            self.owner.clone(),
            trades,
            orders,
            None,
            self.health.clone(),
            self.cancel.clone(),
            true,
        )
        .await;

        loop {
            tokio::select! {
                biased;
                () = self.cancel.cancelled() => return,
                () = tokio::time::sleep(Duration::from_secs(10)) => {}
            }
            let result = tokio::select! {
                biased;
                () = self.cancel.cancelled() => return,
                result = self.reconnect() => result,
            };

            if let Err(e) = result {
                log::warn!("T-Bank sandbox private reconnection deferred: {e:#}");
            }
        }
    }

    async fn reconnect(&self) -> anyhow::Result<()> {
        let (mut trades, mut orders) = {
            let owner = self.owner.lock().await;
            tokio::try_join!(owner.private_stream(), owner.private_order_stream())?
        };
        orders.acknowledge().await?;
        trades.acknowledge(&orders).await?;
        let mut reader = std::pin::pin!(supervise(
            self.owner.clone(),
            trades,
            orders,
            None,
            self.health.clone(),
            self.cancel.clone(),
            false,
        ));
        tokio::select! {
            biased;
            () = &mut reader => anyhow::bail!("new private streams ended during REST reconciliation"),
            result = self.verify_inventory() => result?,
        }
        self.health.0.reconciled.store(true, Ordering::Release);
        log::info!("Restored T-Bank sandbox private streams after REST reconciliation");
        reader.await;
        Ok(())
    }

    async fn verify_inventory(&self) -> anyhow::Result<()> {
        let mut owner = self.owner.lock().await;
        anyhow::ensure!(
            owner.account_access().await?.full_access,
            "sandbox full access required"
        );
        owner
            .verify_delayed_order_acknowledgement(&self.instruments, self.max_pages)
            .await?;
        owner.reconcile_replacement().await?;
        owner.verify_no_stops().await?;
        let before = owner.account_observation(&self.instruments).await?;
        let active = owner.active_requests().await?;
        let mut retained = std::collections::HashSet::new();

        for id in owner.journal().requests() {
            let observation = owner.recover(id).await?;
            if !observation.status.is_terminal() {
                retained.insert(id.to_string());
            } else if observation.lots_executed > 0 {
                let intent = owner
                    .journal()
                    .order(id)
                    .context("missing retained order")?;
                let verified = self
                    .instruments
                    .iter()
                    .find(|i| i.manifest.mapping.instrument == intent.instrument())
                    .context("missing retained order instrument")?;
                owner
                    .fills_for_observation(self.account, id, &observation, verified, self.max_pages)
                    .await?;
            }
        }
        let after = owner.account_observation(&self.instruments).await?;
        anyhow::ensure!(
            active == retained && owner.active_requests().await? == active,
            "broker active inventory changed during reconnection"
        );
        owner.verify_no_stops().await?;
        before.verify_convergence(
            &after,
            get_atomic_clock_realtime().get_time_ns(),
            self.max_age,
            self.max_age,
        )?;
        owner.journal().verify_private_recovery_inventory()?;
        Ok(())
    }
}

async fn retain_financial(
    owner: &tokio::sync::Mutex<SandboxOrderClient>,
    health: &PrivateHealth,
    mut stream: FinancialStream,
) -> anyhow::Result<()> {
    loop {
        let observation = stream.next_observation().await?;
        let _pending = health.pending();
        let mut journal = tokio::time::timeout(MAX_PERSISTENCE_WAIT, owner.lock())
            .await
            .context("private financial journal backpressure exceeded")?;
        journal.retain_financial(observation)?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[rstest::rstest]
    fn generation_lease_clears_health_on_drop() {
        let health = PrivateHealth::default();
        assert!(!health.is_healthy());
        health.activate(true);
        let lease = Lease(health.clone());
        assert!(health.is_healthy());
        let pending = health.pending();
        assert!(health.is_active());
        assert!(!health.is_healthy());
        drop(pending);
        assert!(health.is_healthy());
        drop(lease);
        assert!(!health.is_healthy());
    }
}

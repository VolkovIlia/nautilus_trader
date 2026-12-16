//! Own the private streams as one fail-closed observation generation.
//! No broker RPC is performed while waiting for the journal lock. Each reader
//! has a bounded persistence wait. Losing any required reader invalidates the generation.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use anyhow::Context;
use nautilus_core::time::get_atomic_clock_realtime;
use nautilus_live::{SocketControl, SocketReconnectRequestOutcome as Outcome};
use nautilus_model::identifiers::AccountId;
use nautilus_network::{SocketState, SocketStateSink};
use tokio_util::sync::CancellationToken;

use crate::{
    execution::SandboxOrderClient,
    financial_stream::FinancialStream,
    order_journal::FinancialSource,
    orders::BrokerOrderObservation,
    private_stream::{PrivateOrderStream, PrivateTradeStream},
    provider::VerifiedInstrument,
};

const MAX_PERSISTENCE_WAIT: Duration = Duration::from_secs(15);

#[derive(Debug, Default)]
enum Phase {
    #[default]
    Idle,
    Active {
        reconnect: CancellationToken,
        drained: Arc<tokio::sync::Notify>,
        reconciled: bool,
    },
    Closed,
}

#[derive(Debug, Default)]
struct HealthState {
    phase: Phase,
    sink: Option<SocketStateSink>,
    pending: usize,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct PrivateHealth(Arc<Mutex<HealthState>>);

impl PrivateHealth {
    pub(crate) fn bind(
        control: &SocketControl,
        recoverable: bool,
        startup: Arc<AtomicBool>,
    ) -> Self {
        let health = Self(Arc::new(Mutex::new(HealthState {
            sink: Some(control.sink()),
            ..Default::default()
        })));
        let weak = Arc::downgrade(&health.0);
        control.register(move || {
            let Some(state) = weak.upgrade() else {
                return Outcome::Closed;
            };
            let mut state = state.lock().unwrap();

            if matches!(state.phase, Phase::Closed) {
                return Outcome::Closed;
            }

            // Financial session IDs are pinned until a full client restart.
            if !recoverable {
                return Outcome::Unsupported;
            }

            let Phase::Active {
                reconnect,
                reconciled: true,
                ..
            } = &state.phase
            else {
                return Outcome::AlreadyReconnecting;
            };

            if !startup.load(Ordering::Acquire) || state.pending != 0 {
                return Outcome::Unsupported;
            }

            // Fence admission before waking the reader. Its lease must not
            // publish the same disconnect a second time.
            let wake = reconnect.clone();
            state.phase = Phase::Idle;

            if let Some(sink) = &state.sink {
                sink.publish(SocketState::Disconnected);
            }
            drop(state);
            wake.cancel();
            Outcome::Accepted
        });
        health
    }

    pub(crate) fn is_active(&self) -> bool {
        matches!(self.0.lock().unwrap().phase, Phase::Active { .. })
    }

    pub(crate) fn is_healthy(&self) -> bool {
        let state = self.0.lock().unwrap();
        matches!(
            state.phase,
            Phase::Active {
                reconciled: true,
                ..
            }
        ) && state.pending == 0
    }

    // A replacement may itself trigger private observations. Their readers
    // need the journal mutex before the next wallet reconciliation can run.
    pub(crate) async fn after_private_writes<'a, T>(
        &self,
        mut guard: tokio::sync::MutexGuard<'a, T>,
    ) -> anyhow::Result<tokio::sync::MutexGuard<'a, T>> {
        let journal = tokio::sync::MutexGuard::mutex(&guard);
        let generation = {
            let state = self.0.lock().unwrap();
            let Phase::Active {
                reconciled: true,
                drained,
                ..
            } = &state.phase
            else {
                anyhow::bail!("private streams unavailable after replacement");
            };
            Arc::clone(drained)
        };
        tokio::time::timeout(MAX_PERSISTENCE_WAIT, async {
            loop {
                // Register before checking the count so the last writer cannot
                // finish between the check and the wait.
                let ready = generation.notified();
                {
                    let state = self.0.lock().unwrap();
                    anyhow::ensure!(
                        matches!(&state.phase, Phase::Active { reconciled: true, drained, .. }
                            if Arc::ptr_eq(drained, &generation)),
                        "private stream generation changed during replacement"
                    );

                    if state.pending == 0 {
                        return Ok(guard);
                    }
                }
                drop(guard);
                ready.await;
                guard = journal.lock().await;
            }
        })
        .await
        .context("private journal writes timed out after replacement")?
    }

    pub(crate) fn clear(&self) {
        let old = std::mem::replace(&mut self.0.lock().unwrap().phase, Phase::Closed);

        if let Phase::Active {
            reconnect, drained, ..
        } = old
        {
            drained.notify_waiters();
            reconnect.cancel();
        }
    }

    fn activate(&self, reconciled: bool) -> CancellationToken {
        let reconnect = CancellationToken::new();
        let mut state = self.0.lock().unwrap();

        if matches!(state.phase, Phase::Closed) {
            reconnect.cancel();
            return reconnect;
        }

        state.phase = Phase::Active {
            reconnect: reconnect.clone(),
            drained: Arc::default(),
            reconciled,
        };

        if let Some(sink) = &state.sink {
            sink.publish(SocketState::Connected);
        }
        reconnect
    }

    fn mark_reconciled(&self) -> anyhow::Result<()> {
        let mut state = self.0.lock().unwrap();
        anyhow::ensure!(
            state.pending == 0,
            "private observations pending during reconciliation"
        );
        let Phase::Active { reconciled, .. } = &mut state.phase else {
            anyhow::bail!("private streams ended during reconciliation");
        };
        *reconciled = true;
        Ok(())
    }

    fn pending(&self) -> Pending {
        self.0.lock().unwrap().pending += 1;
        Pending(self.clone())
    }
}
struct Pending(PrivateHealth);
impl Drop for Pending {
    fn drop(&mut self) {
        let mut state = self.0.0.lock().unwrap();
        state.pending -= 1;
        if state.pending == 0
            && let Phase::Active { drained, .. } = &state.phase
        {
            drained.notify_waiters();
        }
    }
}

// Created before the task is submitted, so even an unpolled or aborted task
// invalidates its generation when its future is dropped.
struct Lease(PrivateHealth);
impl Drop for Lease {
    fn drop(&mut self) {
        let mut state = self.0.0.lock().unwrap();

        if let Phase::Active { drained, .. } = &state.phase {
            drained.notify_waiters();
            state.phase = Phase::Idle;

            if let Some(sink) = &state.sink {
                sink.publish(SocketState::Disconnected);
            }
        }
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
    let reconnect = health.activate(reconciled);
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
                let state = orders.next_journal_state().await?;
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
            ()=reconnect.cancelled()=>return,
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
                log::warn!("T-Bank private reconnection deferred: {e:#}");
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
        self.health.mark_reconciled()?;
        log::info!("Restored T-Bank private streams after REST reconciliation");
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
        owner.verify_no_stops().await?;
        let before = owner.account_observation(&self.instruments).await?;
        let (_, facts) = owner
            .refresh_execution_evidence(self.account, &self.instruments, self.max_pages)
            .await?;
        let active = owner.journal().active_execution_venues()?;
        let pending = owner.journal().pending();
        let working = pending
            .iter()
            .map(|id| {
                owner
                    .journal()
                    .latest(*id)
                    .cloned()
                    .context("missing working order")
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let history = owner
            .reconcile_spot_history(&self.instruments, self.max_pages, self.max_age)
            .await?;
        owner
            .journal()
            .rest_spot_baseline()
            .context("missing opening history during private recovery")?
            .verify_retained_extension(&history, &facts, &active)?;

        let after = if active.is_empty() {
            let (_, _, inventory) = owner
                .refresh_cash_snapshot(
                    &self.instruments,
                    FinancialSource::Rest,
                    &history.positions,
                    self.max_age,
                )
                .await?;
            inventory
        } else {
            let inventory = owner
                .verify_active_recovery_inventory(
                    &self.instruments,
                    FinancialSource::Rest,
                    self.max_age,
                )
                .await?;
            inventory.verify_positions(&history.positions)?;

            for prior in working {
                verify_working_order(&prior, owner.journal().latest(prior.request_id))?;
            }
            inventory
        };
        after.recovery_cash_balance(history.cash_nanos)?;
        before.verify_convergence(
            &after,
            get_atomic_clock_realtime().get_time_ns(),
            self.max_age,
            self.max_age,
        )?;
        Ok(())
    }
}

// A cancellation or a further fill can race the history replay. Comparing
// only active IDs misses partial fills and offsetting changes to balances.
fn verify_working_order(
    prior: &BrokerOrderObservation,
    current: Option<&BrokerOrderObservation>,
) -> anyhow::Result<()> {
    let current = current.context("working order missing after private recovery")?;
    let mut expected = prior.clone();
    expected.observed_at = current.observed_at;
    anyhow::ensure!(
        &expected == current,
        "working order changed during private recovery"
    );
    Ok(())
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
    fn private_recovery_requires_unchanged_working_evidence() {
        use crate::orders::BrokerOrderStatus;
        let prior = BrokerOrderObservation {
            request_id: nautilus_core::UUID4::new(),
            venue_order_id: "venue".into(),
            status: BrokerOrderStatus::Partial,
            lots_requested: 4,
            lots_executed: 1,
            actual_commission: None,
            stages: vec![],
            observed_at: 13.into(),
            order_date: Some(12.into()),
        };
        let mut next = prior.clone();
        next.observed_at = 15.into();
        verify_working_order(&prior, Some(&next)).unwrap();
        assert!(verify_working_order(&prior, None).is_err());
        next.lots_executed = 2;
        assert!(verify_working_order(&prior, Some(&next)).is_err());
        next.lots_executed = 1;
        next.status = BrokerOrderStatus::Cancelled;
        assert!(verify_working_order(&prior, Some(&next)).is_err());
        next = prior.clone();
        next.venue_order_id = "other".into();
        assert!(verify_working_order(&prior, Some(&next)).is_err());
    }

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

    #[tokio::test]
    async fn cash_amendment_waits_for_all_private_journal_writers() {
        let health = PrivateHealth::default();
        health.activate(true);
        let journal = tokio::sync::Mutex::new(Vec::new());
        let guard = journal.lock().await;
        let first = health.pending();
        let second = health.pending();
        let writes = async {
            journal.lock().await.push(1);
            drop(first);
            tokio::task::yield_now().await;
            journal.lock().await.push(2);
            drop(second);
        };
        let (ready, ()) = tokio::join!(health.after_private_writes(guard), writes);
        assert_eq!(*ready.unwrap(), [1, 2]);
        assert!(health.is_healthy());
    }

    #[tokio::test]
    async fn cash_amendment_cannot_continue_across_private_generations() {
        let health = PrivateHealth::default();
        let journal = tokio::sync::Mutex::new(());
        health.activate(false);
        assert!(
            health
                .after_private_writes(journal.lock().await)
                .await
                .is_err()
        );
        health.mark_reconciled().unwrap();
        let guard = journal.lock().await;
        let pending = health.pending();
        let restart = async {
            let _guard = journal.lock().await;
            drop(Lease(health.clone()));
            health.activate(true);
            drop(pending);
        };
        let (result, ()) = tokio::join!(health.after_private_writes(guard), restart);
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("generation changed")
        );
    }

    #[rstest::rstest]
    fn private_socket_fences_admission_until_reconciled() {
        use nautilus_common::{
            live::set_system_event_sender,
            messages::{SystemEvent, system::SocketState as State},
        };
        use nautilus_live::SocketReconnectRegistry;
        use nautilus_model::identifiers::ClientId;

        std::thread::spawn(|| {
            let client = ClientId::from("TBANK");
            let registry = SocketReconnectRegistry::default();
            let (sender, mut events) = tokio::sync::mpsc::unbounded_channel();
            set_system_event_sender(sender);
            let control = registry.scope(|| SocketControl::new(client, None, "tbank-private"));
            let startup = Arc::new(AtomicBool::new(false));
            let health = PrivateHealth::bind(&control, true, startup.clone());
            let handle = registry.handle(client, "tbank-private".into()).unwrap();
            let first = health.activate(true);
            let lease = Lease(health.clone());
            assert_eq!(handle.request_reconnect(), Outcome::Unsupported);
            startup.store(true, Ordering::Release);
            let pending = health.pending();
            assert_eq!(handle.request_reconnect(), Outcome::Unsupported);
            assert!(!first.is_cancelled());
            drop(pending);
            assert_eq!(handle.request_reconnect(), Outcome::Accepted);
            assert!(!health.is_active());
            assert!(!health.is_healthy());
            assert!(first.is_cancelled());
            drop(lease);
            assert_eq!(handle.request_reconnect(), Outcome::AlreadyReconnecting);

            let second = health.activate(false);
            let lease = Lease(health.clone());
            assert!(health.is_active());
            assert!(!health.is_healthy());
            assert_eq!(handle.request_reconnect(), Outcome::AlreadyReconnecting);
            let pending = health.pending();
            assert!(health.mark_reconciled().is_err());
            drop(pending);
            assert!(!health.is_healthy());
            health.mark_reconciled().unwrap();
            assert!(health.is_healthy());
            assert!(!second.is_cancelled());
            drop(lease);
            assert!(!health.is_healthy());
            assert!(health.mark_reconciled().is_err());

            health.clear();
            control.deregister();
            assert!(registry.handle(client, "tbank-private".into()).is_none());
            assert!(health.activate(true).is_cancelled());
            let pinned = PrivateHealth::bind(&control, false, startup);
            let token = pinned.activate(true);
            let lease = Lease(pinned.clone());
            let current = registry.handle(client, "tbank-private".into()).unwrap();
            assert_eq!(handle.request_reconnect(), Outcome::Closed);
            assert_eq!(current.request_reconnect(), Outcome::Unsupported);
            assert!(!token.is_cancelled());
            pinned.clear();
            assert!(token.is_cancelled());
            drop(lease);
            assert_eq!(current.request_reconnect(), Outcome::Closed);

            for state in [
                State::Connected,
                State::Disconnected,
                State::Connected,
                State::Disconnected,
                State::Connected,
            ] {
                let SystemEvent::SocketState(event) = events.try_recv().unwrap();
                assert_eq!(event.client_id, client);
                assert_eq!(event.endpoint.as_str(), "tbank-private");
                assert_eq!(event.state, state);
            }
            assert!(events.try_recv().is_err());
        })
        .join()
        .unwrap();
    }
}

//! Own four private streams as one fail-closed observation generation.
//! No broker RPC is performed while waiting for the journal lock. Each reader
//! has a bounded persistence wait; losing either reader invalidates both.

use std::{sync::{Arc,atomic::{AtomicBool,Ordering}},time::Duration};
use anyhow::Context;
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;
use crate::{execution::SandboxOrderClient,private_stream::{PrivateOrderStream,PrivateTradeStream},financial_stream::FinancialStream};

const MAX_PERSISTENCE_WAIT:Duration=Duration::from_secs(15);

#[derive(Clone,Debug,Default)]
pub(crate) struct PrivateHealth(Arc<AtomicBool>);
impl PrivateHealth{
    pub(crate) fn is_healthy(&self)->bool{self.0.load(Ordering::Acquire)}
    pub(crate) fn clear(&self){self.0.store(false,Ordering::Release);}
    fn activate(&self){self.0.store(true,Ordering::Release);}
}

// Created before the task is submitted, so even an unpolled or aborted task
// invalidates its generation when its future is dropped.
struct Lease(PrivateHealth);
impl Drop for Lease{
    fn drop(&mut self){self.0.clear();}
}

pub(crate) fn supervise(owner:Arc<Mutex<SandboxOrderClient>>,
    mut trades:PrivateTradeStream,mut orders:PrivateOrderStream,
    mut positions:FinancialStream,mut portfolio:FinancialStream,
    health:PrivateHealth,cancel:CancellationToken)->impl Future<Output=()>+Send{
    health.activate();
    let lease=Lease(health);
    async move{
        let _lease=lease;
        let trade_owner=Arc::clone(&owner);
        let trade_reader=async move{
            loop{
                let batch=trades.next_batch().await?;
                let mut journal=tokio::time::timeout(MAX_PERSISTENCE_WAIT,trade_owner.lock()).await
                    .context("private trade journal backpressure exceeded")?;
                journal.retain_private_trade(batch)?;
            }
            #[allow(unreachable_code)]
            Ok::<(),anyhow::Error>(())
        };
        let order_owner=Arc::clone(&owner);
        let order_reader=async move{
            loop{
                let state=orders.next_state().await?;
                let mut journal=tokio::time::timeout(MAX_PERSISTENCE_WAIT,order_owner.lock()).await
                    .context("private order journal backpressure exceeded")?;
                journal.retain_private_order(state)?;
            }
            #[allow(unreachable_code)]
            Ok::<(),anyhow::Error>(())
        };
        let position_owner=Arc::clone(&owner);
        let position_reader=async move{
            loop{
                let observation=positions.next_observation().await?;
                let mut journal=tokio::time::timeout(MAX_PERSISTENCE_WAIT,position_owner.lock()).await
                    .context("private positions journal backpressure exceeded")?;
                journal.retain_financial(observation)?;
            }
            #[allow(unreachable_code)]
            Ok::<(),anyhow::Error>(())
        };
        let portfolio_reader=async move{
            loop{
                let observation=portfolio.next_observation().await?;
                let mut journal=tokio::time::timeout(MAX_PERSISTENCE_WAIT,owner.lock()).await
                    .context("private portfolio journal backpressure exceeded")?;
                journal.retain_financial(observation)?;
            }
            #[allow(unreachable_code)]
            Ok::<(),anyhow::Error>(())
        };
        let result=tokio::select!{
            biased;
            ()=cancel.cancelled()=>return,
            result=trade_reader=>result,
            result=order_reader=>result,
            result=position_reader=>result,
            result=portfolio_reader=>result,
        };
        if let Err(error)=result{
            log::warn!("T-Bank private observation generation invalidated: {error:#}");
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn generation_lease_clears_health_on_drop(){
        let health=PrivateHealth::default();
        assert!(!health.is_healthy());
        health.activate();
        let lease=Lease(health.clone());
        assert!(health.is_healthy());
        drop(lease);
        assert!(!health.is_healthy());
    }
}

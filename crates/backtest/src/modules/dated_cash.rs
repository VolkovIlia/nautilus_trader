// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Explicitly sourced, dated cash adjustments for a native simulated account.
//! A cash leg is not a security entitlement or a variation-margin basis change.

use std::{cell::RefCell, collections::HashSet};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    accounts::Account,
    data::Data,
    financial::{CashReason, ExactMoney},
    identifiers::{AccountId, Venue},
    types::{AccountBalance, Money},
};
use nautilus_portfolio::portfolio::Portfolio;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{AccountAdjustmentOutcome, ExchangeContext, SimulationModule, SimulationModuleResult};
#[cfg(feature = "python")]
use crate::python::modules::PySimulationModule;

/// A published absolute cash movement, not a simulated trade or inferred entitlement.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct DatedCashAdjustment {
    pub event_id: String,
    pub source_sha256: String,
    pub effective_at: UnixNanos,
    pub available_at: UnixNanos,
    pub reason: CashReason,
    pub amount: ExactMoney,
}

impl DatedCashAdjustment {
    pub(super) fn validate(&self) -> anyhow::Result<Money> {
        anyhow::ensure!(
            !self.event_id.is_empty()
                && self.event_id.len() <= 512
                && self.event_id.trim() == self.event_id
                && !self.event_id.chars().any(char::is_control),
            "duplicate or invalid cash event identity"
        );
        anyhow::ensure!(
            self.source_sha256.len() == 64
                && self
                    .source_sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "invalid cash source digest"
        );
        anyhow::ensure!(
            !self.effective_at.is_zero() && self.available_at <= self.effective_at,
            "invalid or repeated cash deadline"
        );
        anyhow::ensure!(
            self.amount.currency.code.as_str() == "RUB" && self.amount.amount_nanos != 0,
            "explicit nonzero RUB adjustment required"
        );
        anyhow::ensure!(
            self.reason != CashReason::Tax || self.amount.amount_nanos < 0,
            "tax debit must be negative"
        );
        let decimal = Decimal::try_from_i128_with_scale(self.amount.amount_nanos, 9)?;
        let money = Money::from_decimal_exact(decimal, self.amount.currency)?;
        anyhow::ensure!(money.as_decimal() == decimal, "inexact native adjustment");
        Ok(money)
    }
}

#[derive(Clone, Debug, Default)]
struct State {
    next: usize,
    pending: bool,
    failed: bool,
}

/// Books explicit taxes and external cash transfers into the native simulated
/// account at scheduled deadlines, once per run. No currency conversion,
/// coupon entitlement, or acquisition basis is inferred.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.backtest")
)]
#[cfg_attr(feature = "python", pyo3::pyclass(module = "nautilus_trader.backtest", extends = PySimulationModule, unsendable))]
pub struct DatedCashModule {
    venue: Venue,
    account: AccountId,
    schedule: Vec<(DatedCashAdjustment, Money)>,
    state: RefCell<State>,
}

impl DatedCashModule {
    /// Create a bounded schedule with one atomic monetary adjustment per timestamp.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid identities, future-known events, non-RUB values,
    /// positive taxes, duplicate times or identities, and amounts outside native precision.
    pub fn new(
        venue: Venue,
        account: AccountId,
        mut events: Vec<DatedCashAdjustment>,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            !events.is_empty() && events.len() <= 10_000,
            "invalid cash schedule size"
        );
        anyhow::ensure!(account.get_issuer() == venue, "cash account venue mismatch");
        events.sort_unstable_by_key(|e| e.effective_at);
        let mut ids = HashSet::new();
        let mut prior = None;
        let mut schedule = Vec::with_capacity(events.len());
        for event in events {
            let money = event.validate()?;
            anyhow::ensure!(
                ids.insert(event.event_id.clone()),
                "duplicate or invalid cash event identity"
            );
            anyhow::ensure!(
                prior.is_none_or(|at| at < event.effective_at),
                "invalid or repeated cash deadline"
            );
            prior = Some(event.effective_at);
            schedule.push((event, money));
        }
        Ok(Self {
            venue,
            account,
            schedule,
            state: RefCell::new(State::default()),
        })
    }

    /// Number of successfully acknowledged adjustments for this run.
    #[must_use]
    pub fn applied_count(&self) -> usize {
        self.state.borrow().next
    }

    fn prepare(&self, ts_now: UnixNanos) -> anyhow::Result<Option<Money>> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && !state.pending,
            "cash adjustment acknowledgement unresolved"
        );
        let Some((event, money)) = self.schedule.get(state.next) else {
            return Ok(None);
        };
        anyhow::ensure!(
            ts_now <= event.effective_at,
            "missed dated cash adjustment deadline"
        );
        Ok((ts_now == event.effective_at).then_some(*money))
    }
}

pub(crate) fn checked_cash_adjustment(
    balance: AccountBalance,
    money: Money,
) -> anyhow::Result<AccountBalance> {
    let free = balance
        .free
        .checked_add(money)
        .context("cash adjustment free overflow")?;
    let total = balance
        .total
        .checked_add(money)
        .context("cash adjustment total overflow")?;
    anyhow::ensure!(
        !free.is_negative() && !total.is_negative(),
        "cash adjustment exceeds available funds"
    );
    Ok(AccountBalance {
        free,
        total,
        ..balance
    })
}

impl SimulationModule for DatedCashModule {
    fn cash_event_ids(&self) -> Box<dyn Iterator<Item = &str> + '_> {
        Box::new(
            self.schedule
                .iter()
                .map(|(event, _)| event.event_id.as_str()),
        )
    }

    fn scheduled_deadlines(&self) -> Vec<UnixNanos> {
        self.schedule
            .iter()
            .map(|(event, _)| event.effective_at)
            .collect()
    }
    fn sample_portfolio(&self, portfolio: &Portfolio, at: UnixNanos) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && !state.pending,
            "unresolved cash adjustment"
        );

        if let Some((event, amount)) = self.schedule[..state.next].last()
            && event.effective_at == at
            && event.reason == CashReason::Transfer
        {
            portfolio.record_calculated_transfer(self.account, &event.event_id, at, *amount)?;
        }
        Ok(())
    }

    fn pre_process(&self, _: &Data) -> anyhow::Result<()> {
        Ok(())
    }
    fn process(
        &self,
        ts_now: UnixNanos,
        ctx: &ExchangeContext,
    ) -> anyhow::Result<SimulationModuleResult> {
        anyhow::ensure!(ctx.venue == self.venue, "cash schedule venue mismatch");
        let Some(money) = self.prepare(ts_now)? else {
            return Ok(SimulationModuleResult::NotReady);
        };
        let account = ctx
            .cache
            .account_for_venue(&ctx.venue)
            .context("cash schedule account missing")?;
        anyhow::ensure!(
            Account::id(&*account) == self.account && Account::is_cash_account(&*account),
            "cash schedule account identity/type mismatch"
        );
        let balance = account
            .balance(Some(money.currency))
            .context("cash schedule currency missing")?;
        checked_cash_adjustment(*balance, money)?;
        self.state.borrow_mut().pending = true;
        Ok(SimulationModuleResult::Completed(vec![money]))
    }
    fn acknowledge(&self, outcomes: &[AccountAdjustmentOutcome]) -> anyhow::Result<()> {
        let mut state = self.state.borrow_mut();
        if !state.pending
            || state.failed
            || outcomes.len() != 1
            || outcomes[0] != AccountAdjustmentOutcome::Applied
        {
            state.failed = true;
            anyhow::bail!(
                "dated cash adjustment failed or acknowledgement ambiguous; reset required"
            );
        }
        state.pending = false;
        state.next = state
            .next
            .checked_add(1)
            .context("cash schedule cursor overflow")?;
        Ok(())
    }
    fn log_diagnostics(&self) -> anyhow::Result<()> {
        let state = self.state.borrow();
        anyhow::ensure!(
            !state.failed && !state.pending,
            "unresolved dated cash adjustment"
        );
        log::info!(
            "Dated cash schedule: {} of {} adjustments applied",
            state.next,
            self.schedule.len()
        );
        Ok(())
    }
    fn reset(&self) -> anyhow::Result<()> {
        *self.state.borrow_mut() = State::default();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::Currency;

    use super::*;
    fn event(at: u64, amount: i128) -> DatedCashAdjustment {
        DatedCashAdjustment {
            event_id: format!("cash-{at}"),
            source_sha256: "a".repeat(64),
            effective_at: at.into(),
            available_at: 1_u64.into(),
            reason: CashReason::Transfer,
            amount: ExactMoney {
                currency: "RUB".parse::<Currency>().unwrap(),
                amount_nanos: amount,
            },
        }
    }
    #[rstest::rstest]
    fn moex_cash_schedule_refuses_lookahead_duplicate_deadlines_and_missed_events() {
        let venue = Venue::from("MOEX");
        let account = AccountId::from("MOEX-001");
        let mut future = event(10, 100_000_000_000);
        future.available_at = 11_u64.into();
        assert!(DatedCashModule::new(venue, account, vec![future]).is_err());
        assert!(DatedCashModule::new(venue, account, vec![event(10, 1), event(10, 2)]).is_err());
        let module =
            DatedCashModule::new(venue, account, vec![event(10, 100_000_000_000)]).unwrap();
        assert!(module.prepare(9_u64.into()).unwrap().is_none());
        assert_eq!(
            module.prepare(10_u64.into()).unwrap().unwrap().as_decimal(),
            Decimal::from(100)
        );
        assert!(module.prepare(11_u64.into()).is_err());
        module.state.borrow_mut().pending = true;
        module
            .acknowledge(&[AccountAdjustmentOutcome::Applied])
            .unwrap();
        assert_eq!(module.applied_count(), 1);
        assert!(module.prepare(10_u64.into()).unwrap().is_none());
        module.reset().unwrap();
        assert_eq!(module.applied_count(), 0);
        module.state.borrow_mut().pending = true;
        assert!(module.acknowledge(&[]).is_err());
        assert!(module.prepare(10_u64.into()).is_err());
    }
}

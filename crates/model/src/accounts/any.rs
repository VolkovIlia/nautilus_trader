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

//! Enum wrapper providing a type-erased view over the various concrete [`Account`] implementations.
//!
//! The `AccountAny` enum is primarily used when heterogeneous account types need to be stored in a
//! single collection (e.g. `Vec<AccountAny>`).  Each variant simply embeds one of the concrete
//! account structs defined in this module.

use enum_dispatch::enum_dispatch;
use indexmap::IndexMap;
use nautilus_core::correctness::{CorrectnessResult, CorrectnessResultExt, FAILED};
use serde::{Deserialize, Serialize};

use crate::{
    accounts::{Account, BettingAccount, CashAccount, MarginAccount, WalletAccount},
    enums::{AccountType, LiquiditySide},
    events::{AccountState, OrderFilled},
    fees::MakerTakerFeeRates,
    identifiers::AccountId,
    instruments::InstrumentAny,
    position::Position,
    types::{AccountBalance, Currency, Money, Price, Quantity},
};

/// Represents any account type, so accounts can be held in one collection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[enum_dispatch(Account)]
pub enum AccountAny {
    /// A margin account holding leveraged positions.
    Margin(MarginAccount),
    /// A cash account holding unleveraged positions.
    Cash(CashAccount),
    /// A betting account holding backed and laid stakes.
    Betting(BettingAccount),
    /// A blockchain wallet account holding native and token balances.
    Wallet(WalletAccount),
}

impl AccountAny {
    /// Returns a copy without stored account state events.
    #[must_use]
    pub fn clone_without_events(&self) -> Self {
        match self {
            Self::Margin(margin) => Self::Margin(margin.clone_without_events()),
            Self::Cash(cash) => Self::Cash(cash.clone_without_events()),
            Self::Betting(betting) => Self::Betting(betting.clone_without_events()),
            Self::Wallet(wallet) => Self::Wallet(wallet.clone_without_events()),
        }
    }

    #[must_use]
    pub fn id(&self) -> AccountId {
        Account::id(self)
    }

    #[must_use]
    pub fn last_event(&self) -> Option<AccountState> {
        Account::last_event(self)
    }

    #[must_use]
    pub fn events(&self) -> Vec<AccountState> {
        self.events_ref().to_vec()
    }

    /// Borrows the retained account state events in application order.
    #[must_use]
    pub fn events_ref(&self) -> &[AccountState] {
        let base = match self {
            Self::Margin(account) => &account.base,
            Self::Cash(account) => &account.base,
            Self::Betting(account) => &account.base,
            Self::Wallet(account) => &account.base,
        };

        base.events.as_slice()
    }

    /// Applies an account state event to update the account.
    ///
    /// # Errors
    ///
    /// Returns an error if the event belongs to a different account or the account state cannot be
    /// applied (e.g., negative balance when borrowing is not allowed for a cash account).
    pub fn apply(&mut self, event: AccountState) -> anyhow::Result<()> {
        Account::apply(self, event)
    }

    /// Prepare an account copy with an idempotent fee-only posting and an
    /// accompanying calculated account state. No trade notional is replayed.
    ///
    /// # Errors
    /// Rejects unsupported account types, invalid fees or conflicting postings.
    pub fn settle_deferred_commission(
        &mut self,
        execution_key: &str,
        fee: Money,
        ts_init: nautilus_core::UnixNanos,
    ) -> anyhow::Result<Option<AccountState>> {
        let previous_event_id = self.last_event()
            .ok_or_else(|| anyhow::anyhow!("fee settlement requires an account state anchor"))?
            .event_id;
        let mut next = self.clone();
        let (base, margins) = match &mut next {
            Self::Cash(account) => (&mut account.base, Vec::new()),
            Self::Margin(account) => {
                let mut margins: Vec<_> = account.margins.values().copied().collect();
                margins.extend(account.account_margins.values().copied());
                (&mut account.base, margins)
            }
            _ => anyhow::bail!("unsupported deferred commission account type"),
        };
        if !base.post_deferred_commission(execution_key, fee)? {
            return Ok(None);
        }
        let info = nautilus_core::Params::new(IndexMap::from([
            ("execution.deferred_fee.v1".to_owned(),
                serde_json::to_value((execution_key, fee))?),
            ("execution.deferred_fee.previous_event".to_owned(),
                serde_json::Value::String(previous_event_id.to_string())),
        ]));
        let state = AccountState::new(
            base.id, base.account_type, base.balances.values().copied().collect(),
            margins, false, nautilus_core::UUID4::new(), ts_init, ts_init,
            base.base_currency,
        ).with_info(Some(info));
        next.apply(state.clone())?;
        *self = next;
        Ok(Some(state))
    }

    /// Independently reconstruct a proposed calculated fee event from this
    /// persisted predecessor. This checks the monetary transition, not the
    /// caller's authority to calculate a particular live account.
    ///
    /// # Errors
    /// Rejects inconsistent receipts, stale clocks, duplicate balances or
    /// margins, changed reservations and any unrelated monetary change.
    pub fn validate_deferred_fee_event(&self, proposed: &AccountState) -> anyhow::Result<()> {
        let prior = self.last_event()
            .ok_or_else(|| anyhow::anyhow!("missing fee settlement predecessor"))?;
        anyhow::ensure!(!proposed.is_reported && proposed.account_id == self.id()
            && proposed.account_type == prior.account_type
            && proposed.base_currency == self.base_currency()
            && proposed.event_id != prior.event_id
            && proposed.ts_event == proposed.ts_init
            && proposed.ts_event >= prior.ts_event && proposed.ts_init >= prior.ts_init,
            "invalid fee settlement account identity or clock");

        let info = proposed.info.as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing fee settlement metadata"))?;
        let (key, fee): (String, Money) = serde_json::from_value(
            info.get("execution.deferred_fee.v1")
                .ok_or_else(|| anyhow::anyhow!("missing fee settlement receipt"))?.clone(),
        )?;
        let mut reference = self.clone();
        // Recovered account events do not retain runtime calculation policy.
        // Set it on this disposable verifier only, never on the live account.
        reference.set_calculate_account_state(true);
        let expected = reference.settle_deferred_commission(&key, fee, proposed.ts_init)?
            .ok_or_else(|| anyhow::anyhow!("fee already posted in predecessor"))?;
        anyhow::ensure!(serde_json::to_value(&expected.info)? == serde_json::to_value(&proposed.info)?,
            "fee settlement metadata or predecessor anchor mismatch");

        let balances: std::collections::HashSet<_> = proposed.balances.iter()
            .map(|balance| balance.currency).collect();
        let margins: std::collections::HashSet<_> = proposed.margins.iter()
            .map(|margin| (margin.instrument_id, margin.currency)).collect();
        anyhow::ensure!(balances.len() == proposed.balances.len()
            && margins.len() == proposed.margins.len(),
            "duplicate fee settlement balance or margin");
        anyhow::ensure!(expected.has_same_balances_and_margins(proposed),
            "fee settlement changes balances or margins beyond the exact commission");
        Ok(())
    }

    /// Returns the recorded fee-only posting for a canonical execution key.
    #[must_use]
    pub fn deferred_commission_posting(&self, key: &str) -> Option<Money> {
        match self {
            Self::Cash(account) => account.base.deferred_commission_postings.get(key).copied(),
            Self::Margin(account) => account.base.deferred_commission_postings.get(key).copied(),
            _ => None,
        }
    }

    /// Sets whether account state should be recalculated from order fills.
    pub fn set_calculate_account_state(&mut self, calculate_account_state: bool) {
        match self {
            Self::Margin(margin) => margin.base.calculate_account_state = calculate_account_state,
            Self::Cash(cash) => cash.base.calculate_account_state = calculate_account_state,
            Self::Betting(betting) => {
                betting.base.calculate_account_state = calculate_account_state;
            }
            Self::Wallet(wallet) => {
                wallet.base.calculate_account_state = calculate_account_state;
            }
        }
    }

    #[must_use]
    pub fn balances(&self) -> IndexMap<Currency, AccountBalance> {
        Account::balances(self)
    }

    #[must_use]
    pub fn balances_locked(&self) -> IndexMap<Currency, Money> {
        Account::balances_locked(self)
    }

    #[must_use]
    pub fn base_currency(&self) -> Option<Currency> {
        Account::base_currency(self)
    }

    /// # Errors
    ///
    /// Returns an error if `events` is empty or an account state cannot be created or applied.
    pub fn from_events(events: &[AccountState]) -> anyhow::Result<Self> {
        let Some((init_event, remaining_events)) = events.split_first() else {
            anyhow::bail!("No account events provided to create `AccountAny`");
        };

        let mut account = Self::from_state_checked(init_event.clone())?;
        account.restore_deferred_fee_evidence(init_event)?;
        for event in remaining_events {
            account.apply(event.clone())?;
            account.restore_deferred_fee_evidence(event)?;
        }

        Ok(account)
    }

    // The account event already contains the resulting balances. Restore
    // evidence and commission totals only; never debit that balance again.
    fn restore_deferred_fee_evidence(&mut self, event: &AccountState) -> anyhow::Result<()> {
        let Some(value) = event.info.as_ref()
            .and_then(|info| info.get("execution.deferred_fee.v1"))
        else { return Ok(()); };
        anyhow::ensure!(!event.is_reported, "reported account event contains local fee posting");
        let (key, fee): (String, Money) = serde_json::from_value(value.clone())?;
        anyhow::ensure!(!key.is_empty() && key.len() <= 4096, "invalid restored fee identity");
        let base = match self {
            Self::Cash(account) => &mut account.base,
            Self::Margin(account) => &mut account.base,
            _ => anyhow::bail!("unsupported restored fee posting account"),
        };
        if let Some(previous) = base.deferred_commission_postings.get(&key) {
            anyhow::ensure!(*previous == fee, "conflicting restored fee posting");
            return Ok(());
        }
        base.try_update_commissions(fee)?;
        base.deferred_commission_postings.insert(key, fee);
        Ok(())
    }

    /// # Errors
    ///
    /// Returns an error if calculating P&Ls fails for the underlying account.
    pub fn calculate_pnls(
        &self,
        instrument: &InstrumentAny,
        fill: &OrderFilled,
        position: Option<Position>,
    ) -> anyhow::Result<Vec<Money>> {
        Account::calculate_pnls(self, instrument, fill, position)
    }

    /// # Errors
    ///
    /// Returns an error if calculating commission fails for the underlying account.
    pub fn calculate_commission(
        &self,
        instrument: &InstrumentAny,
        last_qty: Quantity,
        last_px: Price,
        liquidity_side: LiquiditySide,
        fee_rates: MakerTakerFeeRates,
        use_quote_for_inverse: Option<bool>,
    ) -> anyhow::Result<Money> {
        Account::calculate_commission(
            self,
            instrument,
            last_qty,
            last_px,
            liquidity_side,
            fee_rates,
            use_quote_for_inverse,
        )
    }

    #[must_use]
    pub fn balance(&self, currency: Option<Currency>) -> Option<&AccountBalance> {
        Account::balance(self, currency)
    }
}

impl AccountAny {
    /// Creates an `AccountAny` from an `AccountState`.
    ///
    /// # Errors
    ///
    /// Returns an error if a wallet account state is invalid.
    pub fn try_from_state(event: AccountState) -> Result<Self, &'static str> {
        Self::from_state_checked(event).map_err(|_| "Invalid wallet account state")
    }

    fn from_state_checked(event: AccountState) -> CorrectnessResult<Self> {
        match event.account_type {
            AccountType::Margin => Ok(Self::Margin(MarginAccount::new(event, false))),
            AccountType::Cash => Ok(Self::Cash(CashAccount::new(event, false, false))),
            AccountType::Betting => Ok(Self::Betting(BettingAccount::new(event, false))),
            AccountType::Wallet => Ok(Self::Wallet(WalletAccount::new_checked(event, false)?)),
        }
    }
}

impl From<AccountState> for AccountAny {
    /// Creates an `AccountAny` from an `AccountState`.
    ///
    /// # Panics
    ///
    /// Panics if a wallet account state is invalid.
    /// Use [`AccountAny::try_from_state`] for fallible conversion.
    fn from(event: AccountState) -> Self {
        Self::from_state_checked(event).expect_display(FAILED)
    }
}

impl PartialEq for AccountAny {
    fn eq(&self, other: &Self) -> bool {
        self.id() == other.id()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nautilus_core::{UUID4, UnixNanos};
    use rstest::rstest;
    use rust_decimal::Decimal;

    use crate::{
        accounts::{
            Account, AccountAny,
            margin_model::{MarginModel, MarginModelAny, StandardMarginModel},
        },
        events::{AccountState, account::stubs::*},
        identifiers::{AccountId, InstrumentId},
        types::Money,
    };

    #[rstest]
    fn test_from_events_empty_returns_error() {
        let events: Vec<AccountState> = vec![];
        let result = AccountAny::from_events(&events);

        assert_eq!(
            result.unwrap_err().to_string(),
            "No account events provided to create `AccountAny`"
        );
    }

    #[rstest]
    fn test_deferred_commission_event_replay_does_not_debit_again(cash_account_state: AccountState) {
        let currency = cash_account_state.balances[0].currency;
        let fee = Money::new(1.25, currency);
        let initial = cash_account_state.balances[0];
        let mut account = AccountAny::try_from_state(cash_account_state).unwrap();
        account.set_calculate_account_state(true);
        let state = account.settle_deferred_commission("trade-1", fee, UnixNanos::default())
            .unwrap().unwrap();
        assert!(account.settle_deferred_commission("trade-1", fee, UnixNanos::default())
            .unwrap().is_none());
        let posted = account.balance(Some(currency)).unwrap();
        assert_eq!(posted.total, initial.total.checked_sub(fee).unwrap());
        assert_eq!(posted.free, initial.free.checked_sub(fee).unwrap());
        assert_eq!(posted.locked, initial.locked);
        // Exercise the same event serialization boundary used by persistent stores.
        let events: Vec<AccountState> =
            serde_json::from_str(&serde_json::to_string(&account.events()).unwrap()).unwrap();
        let mut restored = AccountAny::from_events(&events).unwrap();
        assert_eq!(restored.deferred_commission_posting("trade-1"), Some(fee));
        assert_eq!(restored.balances(), account.balances());
        restored.set_calculate_account_state(true);
        assert!(restored.settle_deferred_commission("trade-1", fee, UnixNanos::default())
            .unwrap().is_none());
        assert_eq!(restored.last_event().unwrap().event_id, state.event_id);
        let before = restored.balances();
        assert!(restored.settle_deferred_commission(
            "trade-1", Money::new(2.0, currency), UnixNanos::default(),
        ).is_err());
        assert_eq!(restored.balances(), before);
        assert_eq!(restored.deferred_commission_posting("trade-1"), Some(fee));
    }

    #[test]
    fn test_deferred_fee_event_rejects_unrelated_monetary_changes() {
        let mut initial = cash_account_state_multi();
        initial.ts_event = UnixNanos::from(1);
        initial.ts_init = initial.ts_event;
        let currency = initial.balances[0].currency;
        let prior = AccountAny::from_events(&[initial]).unwrap();
        let fee = Money::new(0.25, currency);
        let mut calculated = prior.clone();
        calculated.set_calculate_account_state(true);
        let event = calculated.settle_deferred_commission(
            "trade-exact", fee, UnixNanos::from(2),
        ).unwrap().unwrap();
        prior.validate_deferred_fee_event(&event).unwrap();
        assert!(calculated.validate_deferred_fee_event(&event).is_err());

        let mut duplicate = event.clone();
        duplicate.balances.push(duplicate.balances[0]);
        assert!(prior.validate_deferred_fee_event(&duplicate).is_err());
        let mut missing = event.clone();
        missing.balances.pop();
        assert!(prior.validate_deferred_fee_event(&missing).is_err());
        let mut wrong = event.clone();
        let other = wrong.balances.iter_mut().find(|b| b.currency != currency).unwrap();
        let delta = Money::new(1.0, other.currency);
        other.total = other.total.checked_add(delta).unwrap();
        other.free = other.free.checked_add(delta).unwrap();
        assert!(prior.validate_deferred_fee_event(&wrong).is_err());

        let mut wrong = event.clone();
        let balance = wrong.balances.iter_mut().find(|b| b.currency == currency).unwrap();
        balance.total = balance.total.checked_sub(fee).unwrap();
        balance.free = balance.free.checked_sub(fee).unwrap();
        assert!(prior.validate_deferred_fee_event(&wrong).is_err());
        let mut wrong = event.clone();
        let balance = wrong.balances.iter_mut().find(|b| b.currency == currency).unwrap();
        balance.locked = balance.locked.checked_add(fee).unwrap();
        balance.free = balance.free.checked_sub(fee).unwrap();
        assert!(prior.validate_deferred_fee_event(&wrong).is_err());

        let mut stale = event.clone();
        stale.ts_event = UnixNanos::default();
        stale.ts_init = stale.ts_event;
        assert!(prior.validate_deferred_fee_event(&stale).is_err());

        for fee in [Money::zero(currency), Money::new(-0.25, currency)] {
            let mut reference = prior.clone();
            reference.set_calculate_account_state(true);
            let event = reference.settle_deferred_commission("trade-signed", fee, UnixNanos::from(2))
                .unwrap().unwrap();
            prior.validate_deferred_fee_event(&event).unwrap();
        }
    }

    #[rstest]
    fn test_deferred_fee_receipt_survives_account_event_pruning(
        cash_account_state: AccountState,
    ) {
        let currency = cash_account_state.balances[0].currency;
        let mut account = AccountAny::try_from_state(cash_account_state).unwrap();
        account.set_calculate_account_state(true);
        let fee = Money::new(1.25, currency);
        account.settle_deferred_commission("trade-pruned", fee, UnixNanos::from(1))
            .unwrap().unwrap();
        let mut latest = account.last_event().unwrap();
        latest.info = None;
        latest.event_id = UUID4::new();
        latest.ts_event = UnixNanos::from(2);
        latest.ts_init = latest.ts_event;
        account.apply(latest.clone()).unwrap();
        Account::purge_account_events(&mut account, UnixNanos::from(3), 0);
        assert_eq!(account.events().len(), 2);
        let mut restored = AccountAny::from_events(&account.events()).unwrap();
        assert_eq!(restored.last_event().unwrap().event_id, latest.event_id);
        assert_eq!(restored.deferred_commission_posting("trade-pruned"), Some(fee));
        assert_eq!(restored.balances(), account.balances());
        restored.set_calculate_account_state(true);
        assert!(restored.settle_deferred_commission(
            "trade-pruned", fee, UnixNanos::from(4),
        ).unwrap().is_none());
    }

    #[rstest]
    fn test_from_events_single_cash_event(cash_account_state: AccountState) {
        let result = AccountAny::from_events(&[cash_account_state]);
        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), AccountAny::Cash(_)));
    }

    #[rstest]
    fn test_from_events_rejects_different_account(cash_account_state: AccountState) {
        let mut different_account = cash_account_state.clone();
        different_account.account_id = AccountId::from("OTHER-001");

        let result = AccountAny::from_events(&[cash_account_state, different_account]);

        assert_eq!(
            result.unwrap_err().to_string(),
            "Account event had a different account ID: expected SIM-001, received OTHER-001"
        );
    }

    #[rstest]
    #[case::cash(cash_account_state())]
    #[case::margin(margin_account_state())]
    #[case::betting(betting_account_state())]
    #[case::wallet(wallet_account_state())]
    fn test_apply_rejects_different_account_without_mutation(#[case] state: AccountState) {
        let mut account = AccountAny::try_from_state(state.clone()).unwrap();
        let balances_before = account.balances();
        let mut foreign = state;
        foreign.account_id = AccountId::from("OTHER-001");

        let error = account.apply(foreign).unwrap_err();

        assert_eq!(
            error.to_string(),
            "Account event had a different account ID: expected SIM-001, received OTHER-001"
        );
        assert_eq!(account.event_count(), 1);
        assert_eq!(account.balances(), balances_before);
    }

    #[rstest]
    #[case::cash(cash_account_state())]
    #[case::margin(margin_account_state())]
    #[case::betting(betting_account_state())]
    #[case::wallet(wallet_account_state())]
    fn test_delegated_state_accessors(#[case] first: AccountState) {
        let mut account = AccountAny::try_from_state(first.clone()).unwrap();
        let mut last = first.clone();
        last.event_id = UUID4::new();
        last.ts_event = UnixNanos::from(42);
        account.apply(last.clone()).unwrap();
        let balance = last.balances[0];

        assert_eq!(account.last_event(), Some(last.clone()));
        assert_eq!(account.events_ref(), &[first.clone(), last.clone()]);
        assert_eq!(account.events_ref()[1].ts_event, last.ts_event);
        assert_eq!(account.events(), vec![first, last.clone()]);
        assert_eq!(account.base_currency(), last.base_currency);
        assert_eq!(
            account.balances_locked().get(&balance.currency),
            Some(&balance.locked)
        );
        assert_eq!(account.balances().get(&balance.currency), Some(&balance));
    }

    #[rstest]
    fn test_equality_compares_account_ids(cash_account_state: AccountState) {
        let account = AccountAny::try_from_state(cash_account_state.clone()).unwrap();
        let same = AccountAny::try_from_state(cash_account_state.clone()).unwrap();
        let mut other_state = cash_account_state;
        other_state.account_id = AccountId::from("OTHER-001");
        let other = AccountAny::try_from_state(other_state).unwrap();

        assert_eq!(account, same);
        assert_ne!(account, other);
    }

    #[rstest]
    fn test_from_events_single_margin_event(margin_account_state: AccountState) {
        let result = AccountAny::from_events(&[margin_account_state]);
        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), AccountAny::Margin(_)));
    }

    #[rstest]
    #[case::cash(cash_account_state())]
    #[case::margin(margin_account_state())]
    #[case::betting(betting_account_state())]
    #[case::wallet(wallet_account_state())]
    fn test_clone_without_events_preserves_current_state(#[case] state: AccountState) {
        let currency = state.balances[0].currency;
        let instrument_id = InstrumentId::from("CLONE-TEST.SIM");
        let locked = Money::from_decimal(Decimal::new(725, 2), currency).unwrap();
        let commission = Money::from_decimal(Decimal::new(135, 2), currency).unwrap();
        let mut account = AccountAny::try_from_state(state.clone()).unwrap();
        account.apply(state).unwrap();
        let base = match &mut account {
            AccountAny::Margin(account) => &mut account.base,
            AccountAny::Cash(account) => &mut account.base,
            AccountAny::Betting(account) => &mut account.base,
            AccountAny::Wallet(account) => &mut account.base,
        };

        base.calculate_account_state = true;
        base.commissions.insert(currency, commission);

        match &mut account {
            AccountAny::Margin(account) => {
                account.set_default_leverage(Decimal::new(7, 0));
                account.set_leverage(instrument_id, Decimal::new(3, 0));
                account.set_margin_model(MarginModelAny::Standard(StandardMarginModel).into());
            }
            AccountAny::Cash(account) => {
                account.allow_borrowing = true;
                account
                    .balances_locked
                    .insert((instrument_id, currency), locked);
            }
            AccountAny::Betting(account) => {
                account
                    .balances_locked
                    .insert((instrument_id, currency), locked);
            }
            AccountAny::Wallet(account) => {
                account
                    .balances_locked
                    .insert((instrument_id, currency), locked);
            }
        }

        let cloned = account.clone_without_events();
        let mut expected = account.clone();
        match &mut expected {
            AccountAny::Margin(account) => account.base.events = Arc::default(),
            AccountAny::Cash(account) => account.base.events = Arc::default(),
            AccountAny::Betting(account) => account.base.events = Arc::default(),
            AccountAny::Wallet(account) => account.base.events = Arc::default(),
        }

        assert_eq!(account.event_count(), 2);
        assert_eq!(cloned.event_count(), 0);

        match (&account, &cloned) {
            (AccountAny::Margin(source), AccountAny::Margin(cloned)) => {
                assert_eq!(cloned.margin_model().name(), source.margin_model().name());
                assert_eq!(cloned.margin_model().name(), "standard");
            }
            (AccountAny::Cash(source), AccountAny::Cash(cloned)) => {
                assert_eq!(cloned.balances_locked, source.balances_locked);
                assert!(cloned.allow_borrowing);
            }
            (AccountAny::Betting(source), AccountAny::Betting(cloned)) => {
                assert_eq!(cloned.balances_locked, source.balances_locked);
            }
            (AccountAny::Wallet(source), AccountAny::Wallet(cloned)) => {
                assert_eq!(cloned.balances_locked, source.balances_locked);
            }
            _ => panic!("cloned account variant changed"),
        }

        assert_eq!(
            serde_json::to_value(&cloned).unwrap(),
            serde_json::to_value(&expected).unwrap()
        );
    }

    #[rstest]
    fn test_try_from_state_cash(cash_account_state: AccountState) {
        let result: Result<AccountAny, &'static str> =
            AccountAny::try_from_state(cash_account_state);
        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), AccountAny::Cash(_)));
    }

    #[rstest]
    fn test_try_from_state_margin(margin_account_state: AccountState) {
        let result = AccountAny::try_from_state(margin_account_state);
        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), AccountAny::Margin(_)));
    }

    #[rstest]
    fn test_try_from_state_betting(betting_account_state: AccountState) {
        let result = AccountAny::try_from_state(betting_account_state);
        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), AccountAny::Betting(_)));
    }

    #[rstest]
    fn test_try_from_state_wallet(wallet_account_state: AccountState) {
        let result = AccountAny::try_from_state(wallet_account_state);
        assert!(result.is_ok());
        assert!(matches!(result.unwrap(), AccountAny::Wallet(_)));
    }

    #[rstest]
    fn test_try_from_state_invalid_wallet_returns_static_error() {
        let result: Result<AccountAny, &'static str> =
            AccountAny::try_from_state(invalid_wallet_state());

        assert_eq!(result.unwrap_err(), "Invalid wallet account state");
    }

    #[rstest]
    fn test_from_events_wallet_applies_sequence(
        wallet_account_state: AccountState,
        wallet_account_state_changed: AccountState,
    ) {
        let result = AccountAny::from_events(&[wallet_account_state, wallet_account_state_changed]);
        assert!(result.is_ok());
        let account = result.unwrap();
        assert!(matches!(account, AccountAny::Wallet(_)));
        assert_eq!(account.event_count(), 2);
    }

    #[rstest]
    fn test_from_events_wallet_rejects_negative_initial_balance() {
        let result = AccountAny::from_events(&[invalid_wallet_state()]);

        assert!(result.is_err());
        assert_eq!(
            result.unwrap_err().to_string(),
            "Wallet account balance total was negative"
        );
    }

    #[rstest]
    #[case::cash(cash_account_state(), "Cash")]
    #[case::margin(margin_account_state(), "Margin")]
    #[case::betting(betting_account_state(), "Betting")]
    #[case::wallet(wallet_account_state(), "Wallet")]
    fn test_serde_round_trip_preserves_variant_payload(
        #[case] state: AccountState,
        #[case] expected_variant: &str,
    ) {
        let account = AccountAny::try_from_state(state).unwrap();

        let value = serde_json::to_value(&account).unwrap();
        let object = value.as_object().unwrap();
        assert_eq!(object.len(), 1);
        assert!(object.contains_key(expected_variant));

        let deserialized: AccountAny = serde_json::from_value(value).unwrap();
        assert_eq!(deserialized.id(), account.id());
        assert_eq!(deserialized.events(), account.events());
        assert_eq!(deserialized.balances(), account.balances());
    }

    #[rstest]
    #[case::cash(include_str!("../../test_data/account_legacy_cash.json"), "Cash")]
    #[case::margin(include_str!("../../test_data/account_legacy_margin.json"), "Margin")]
    #[case::betting(include_str!("../../test_data/account_legacy_betting.json"), "Betting")]
    fn test_deserializes_legacy_payload(#[case] json: &str, #[case] expected_variant: &str) {
        let account: AccountAny = serde_json::from_str(json).unwrap();
        let variant = match &account {
            AccountAny::Cash(_) => "Cash",
            AccountAny::Margin(_) => "Margin",
            AccountAny::Betting(_) => "Betting",
            AccountAny::Wallet(_) => "Wallet",
        };

        assert_eq!(variant, expected_variant);
        assert_eq!(account.event_count(), 1);
    }

    fn invalid_wallet_state() -> AccountState {
        AccountState::new(
            AccountId::from("WALLET-001"),
            crate::enums::AccountType::Wallet,
            vec![crate::types::AccountBalance::new(
                crate::types::Money::from("-1 ETH"),
                crate::types::Money::from("0 ETH"),
                crate::types::Money::from("-1 ETH"),
            )],
            vec![],
            true,
            crate::identifiers::stubs::uuid4(),
            0.into(),
            0.into(),
            None,
        )
    }
}

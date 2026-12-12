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
    reports::{
        ExecutionFeeCorrectionDraft, ExecutionFeeCorrectionFact, deferred_execution_fee_key,
    },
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

/// Reserved account-event metadata for an explicit final fee correction.
pub const EXECUTION_FEE_CORRECTION_INFO_KEY: &str = "execution.fee_correction.v1";

/// Append-only monetary receipt. The broker evidence and position
/// predecessors must be retained separately in the same durable transaction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionFeeCorrectionReceipt {
    draft: ExecutionFeeCorrectionDraft,
    previous_event_id: nautilus_core::UUID4,
}

fn correction_receipt(
    event: &AccountState,
) -> anyhow::Result<Option<ExecutionFeeCorrectionReceipt>> {
    event
        .info
        .as_ref()
        .and_then(|info| info.get(EXECUTION_FEE_CORRECTION_INFO_KEY))
        .map(|value| serde_json::from_value(value.clone()).map_err(Into::into))
        .transpose()
}

/// Exact account projection change for one currency, netted across every
/// execution in the correction batch.
#[derive(Clone, Debug, PartialEq)]
pub struct ExecutionFeeBalanceCorrection {
    pub previous_balance: AccountBalance,
    pub corrected_balance: AccountBalance,
    pub previous_commission_total: Option<Money>,
    pub corrected_commission_total: Money,
}

/// Read-only preparation, not an account event or authorization to apply a
/// broker correction. The eventual durable transaction must independently
/// verify broker evidence, original order and positions, reconstruct this
/// plan against locked predecessors, and record its receipt.
#[derive(Clone, Debug, PartialEq)]
pub struct PreparedExecutionFeeAccountCorrection {
    pub draft: ExecutionFeeCorrectionDraft,
    pub previous_event_id: nautilus_core::UUID4,
    pub balances: Vec<ExecutionFeeBalanceCorrection>,
}

impl AccountAny {
    /// Stage the exact cash difference of a final fee correction without
    /// modifying the account, replaying notional, or accepting new trades.
    /// Only fees already identified by a deferred posting can be staged.
    /// Ordinary fill commissions without such a receipt require a separate
    /// proof of their original cash posting.
    ///
    /// # Errors
    /// Returns an error if it encounters broker-owned balances, unsupported account types, stale
    /// or missing fee receipts, inconsistent currencies and invalid net balances.
    pub fn prepare_execution_fee_account_correction(
        &self,
        draft: &ExecutionFeeCorrectionDraft,
    ) -> anyhow::Result<PreparedExecutionFeeAccountCorrection> {
        draft.validate()?;
        anyhow::ensure!(
            draft.account_id == self.id(),
            "fee correction account mismatch"
        );
        // Even a later correction returning a fee to its original amount
        // cannot make the same broker evidence eligible for another debit.
        for event in self.events_ref() {
            if let Some(receipt) = correction_receipt(event)? {
                anyhow::ensure!(
                    receipt.draft.evidence_sha256 != draft.evidence_sha256,
                    "fee correction evidence already committed"
                );
            }
        }
        let previous_event_id = self
            .last_event()
            .ok_or_else(|| anyhow::anyhow!("fee correction requires an account state anchor"))?
            .event_id;
        let base = match self {
            Self::Cash(account) => &account.base,
            Self::Margin(account) => &account.base,
            _ => anyhow::bail!("unsupported fee correction account type"),
        };
        anyhow::ensure!(base.calculate_account_state, "broker owns account balances");

        // Validate every predecessor before producing any balance changes.
        // Net signed differences per currency: a refund may fund another
        // fee increase in the same indivisible batch.
        let mut deltas: IndexMap<Currency, Money> = IndexMap::new();

        for change in &draft.changes {
            let key = deferred_execution_fee_key(draft.instrument_id, change.trade_id);
            let posted = base.deferred_commission_postings.get(&key).ok_or_else(|| {
                anyhow::anyhow!("missing original fee posting for {}", change.trade_id)
            })?;
            let currency = posted.currency;
            anyhow::ensure!(
                *posted == change.previous
                    && currency.precision == change.previous.currency.precision
                    && currency.precision == change.corrected.currency.precision,
                "stale or inconsistent fee correction predecessor for {}",
                change.trade_id
            );
            let balance = base
                .balances
                .get(&currency)
                .ok_or_else(|| anyhow::anyhow!("missing correction currency balance"))?;
            anyhow::ensure!(
                balance.currency.precision == currency.precision,
                "fee correction currency precision differs from account balance"
            );
            let delta = change
                .corrected
                .checked_sub(change.previous)
                .ok_or_else(|| anyhow::anyhow!("fee correction difference overflow"))?;
            let aggregate = deltas
                .entry(currency)
                .or_insert_with(|| Money::zero(currency));
            anyhow::ensure!(
                aggregate.currency.precision == currency.precision,
                "inconsistent fee correction currency precision"
            );
            *aggregate = aggregate
                .checked_add(delta)
                .ok_or_else(|| anyhow::anyhow!("net fee correction overflow"))?;
        }

        let mut balances = Vec::with_capacity(deltas.len());
        for (currency, delta) in deltas {
            let previous_balance = *base
                .balances
                .get(&currency)
                .ok_or_else(|| anyhow::anyhow!("missing correction currency balance"))?;
            let previous_commission_total = base.commission(&currency);
            if let Some(total) = previous_commission_total {
                anyhow::ensure!(
                    total.currency.precision == currency.precision,
                    "fee correction commission total precision mismatch"
                );
            }
            let (corrected_balance, corrected_commission_total) =
                base.prepare_deferred_commission(delta)?;
            balances.push(ExecutionFeeBalanceCorrection {
                previous_balance,
                corrected_balance,
                previous_commission_total,
                corrected_commission_total,
            });
        }
        Ok(PreparedExecutionFeeAccountCorrection {
            draft: draft.clone(),
            previous_event_id,
            balances,
        })
    }

    /// Check that a prepared correction still matches the current monetary
    /// projection and fee predecessors. This is a staging check, not a
    /// substitute for the durable transaction or broker authorization.
    ///
    /// # Errors
    /// Returns an error if it encounters a stale or modified preparation.
    pub fn validate_prepared_execution_fee_account_correction(
        &self,
        prepared: &PreparedExecutionFeeAccountCorrection,
    ) -> anyhow::Result<()> {
        let expected = self.prepare_execution_fee_account_correction(&prepared.draft)?;
        anyhow::ensure!(
            &expected == prepared,
            "stale or modified fee correction preparation"
        );
        Ok(())
    }

    /// Prepare an append-only account event, without mutating this account.
    /// This is not authorization to apply the event: it must be committed with
    /// the independently verified broker evidence and all affected positions.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid fee predecessors, stale clocks and invalid
    /// balances.
    pub fn prepare_execution_fee_correction_event(
        &self,
        draft: &ExecutionFeeCorrectionDraft,
        ts_init: nautilus_core::UnixNanos,
    ) -> anyhow::Result<AccountState> {
        let plan = self.prepare_execution_fee_account_correction(draft)?;
        self.build_execution_fee_correction_event(&plan, ts_init)
    }

    fn build_execution_fee_correction_event(
        &self,
        plan: &PreparedExecutionFeeAccountCorrection,
        ts_init: nautilus_core::UnixNanos,
    ) -> anyhow::Result<AccountState> {
        let prior = self
            .last_event()
            .ok_or_else(|| anyhow::anyhow!("missing fee correction account predecessor"))?;
        anyhow::ensure!(
            prior.event_id == plan.previous_event_id
                && ts_init >= prior.ts_init
                && ts_init >= prior.ts_event
                && ts_init >= plan.draft.verified_at,
            "stale fee correction event clock or anchor"
        );
        let mut balances = self.balances();
        for change in &plan.balances {
            balances.insert(change.corrected_balance.currency, change.corrected_balance);
        }
        let margins = match self {
            Self::Cash(_) => Vec::new(),
            Self::Margin(account) => {
                let mut margins: Vec<_> = account.margins.values().copied().collect();
                margins.extend(account.account_margins.values().copied());
                margins
            }
            _ => anyhow::bail!("unsupported fee correction account type"),
        };
        let receipt = ExecutionFeeCorrectionReceipt {
            draft: plan.draft.clone(),
            previous_event_id: plan.previous_event_id,
        };
        let info = nautilus_core::Params::new(IndexMap::from([(
            EXECUTION_FEE_CORRECTION_INFO_KEY.to_owned(),
            serde_json::to_value(receipt)?,
        )]));
        Ok(AccountState::new(
            self.id(),
            prior.account_type,
            balances.values().copied().collect(),
            margins,
            false,
            nautilus_core::UUID4::new(),
            ts_init,
            ts_init,
            self.base_currency(),
        )
        .with_info(Some(info)))
    }

    /// Reconstruct and verify a correction event from the exact predecessor.
    /// Persistent history does not preserve the runtime calculation policy;
    /// enable it only on a disposable verifier. This does not establish
    /// authority to calculate a live account.
    ///
    /// # Errors
    /// Returns an error if it encounters duplicate evidence, wrong anchors, foreign or reported
    /// events, invalid clocks, duplicate balances or margins, and monetary tampering.
    pub fn validate_execution_fee_correction_event(
        &self,
        proposed: &AccountState,
    ) -> anyhow::Result<PreparedExecutionFeeAccountCorrection> {
        let receipt = correction_receipt(proposed)?
            .ok_or_else(|| anyhow::anyhow!("missing fee correction receipt"))?;
        let mut reference = self.clone();
        reference.set_calculate_account_state(true);
        let plan = reference.prepare_execution_fee_account_correction(&receipt.draft)?;
        let expected = reference.build_execution_fee_correction_event(&plan, proposed.ts_init)?;
        anyhow::ensure!(
            !proposed.is_reported
                && proposed.account_id == expected.account_id
                && proposed.account_type == expected.account_type
                && proposed.base_currency == expected.base_currency
                && proposed.ts_event == expected.ts_event
                && !self
                    .events_ref()
                    .iter()
                    .any(|event| event.event_id == proposed.event_id)
                && serde_json::to_value(&proposed.info)? == serde_json::to_value(&expected.info)?,
            "invalid fee correction account identity, clock or receipt anchor"
        );
        let balances: std::collections::HashSet<_> = proposed
            .balances
            .iter()
            .map(|balance| balance.currency)
            .collect();
        let margins: std::collections::HashSet<_> = proposed
            .margins
            .iter()
            .map(|margin| (margin.instrument_id, margin.currency))
            .collect();
        anyhow::ensure!(
            balances.len() == proposed.balances.len()
                && margins.len() == proposed.margins.len()
                && expected.has_same_balances_and_margins(proposed),
            "fee correction changes balances or margins beyond the exact difference"
        );
        Ok(plan)
    }

    /// Verify a complete retained correction batch against the account's
    /// already recovered receipt and fee posting index. This is a read-only
    /// consistency check; it does not authenticate broker evidence or prove
    /// that the supplied original facts came from durable execution storage.
    ///
    /// # Errors
    /// Returns an error if it encounters missing receipts, partial or conflicting batches,
    /// duplicate event identities, and fee postings inconsistent with the receipt.
    pub fn validate_retained_execution_fee_correction(
        &self,
        records: &[ExecutionFeeCorrectionFact],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !records.is_empty() && records.len() <= 4096,
            "invalid retained correction fact inventory"
        );
        let first = &records[0];
        let mut events = self
            .events_ref()
            .iter()
            .filter(|event| event.event_id == first.account_event_id);
        let event = events
            .next()
            .ok_or_else(|| anyhow::anyhow!("missing retained fee correction account receipt"))?;
        anyhow::ensure!(
            events.next().is_none()
                && event.account_id == self.id()
                && !event.is_reported
                && event.ts_event == event.ts_init,
            "ambiguous or invalid retained fee correction receipt"
        );
        let receipt = correction_receipt(event)?
            .ok_or_else(|| anyhow::anyhow!("missing retained fee correction metadata"))?;
        anyhow::ensure!(
            receipt.draft.account_id == self.id(),
            "retained fee correction receipt belongs to another account"
        );
        let originals: Vec<_> = records
            .iter()
            .map(|record| record.original.clone())
            .collect();
        let expected = ExecutionFeeCorrectionFact::prepare_batch(
            &receipt.draft,
            &originals,
            event.event_id,
            event.ts_init,
        )?;
        anyhow::ensure!(
            serde_json::to_value(&expected)? == serde_json::to_value(records)?,
            "retained correction fact batch differs from account receipt"
        );

        for change in &receipt.draft.changes {
            let key = deferred_execution_fee_key(receipt.draft.instrument_id, change.trade_id);
            anyhow::ensure!(
                self.deferred_commission_posting(&key) == Some(change.corrected),
                "retained correction fact differs from recovered fee posting"
            );
        }
        Ok(())
    }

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
        anyhow::ensure!(
            correction_receipt(&event)?.is_none(),
            "explicit fee correction requires an atomic committed recovery path"
        );
        Account::apply(self, event)
    }

    /// Prepare an account copy with an idempotent fee-only posting and an
    /// accompanying calculated account state. No trade notional is replayed.
    ///
    /// # Errors
    /// Returns an error if it encounters unsupported account types, invalid fees or conflicting
    /// postings.
    pub fn settle_deferred_commission(
        &mut self,
        execution_key: &str,
        fee: Money,
        ts_init: nautilus_core::UnixNanos,
    ) -> anyhow::Result<Option<AccountState>> {
        let previous_event_id = self
            .last_event()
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
            (
                "execution.deferred_fee.v1".to_owned(),
                serde_json::to_value((execution_key, fee))?,
            ),
            (
                "execution.deferred_fee.previous_event".to_owned(),
                serde_json::Value::String(previous_event_id.to_string()),
            ),
        ]));
        let state = AccountState::new(
            base.id,
            base.account_type,
            base.balances.values().copied().collect(),
            margins,
            false,
            nautilus_core::UUID4::new(),
            ts_init,
            ts_init,
            base.base_currency,
        )
        .with_info(Some(info));
        next.apply(state.clone())?;
        *self = next;
        Ok(Some(state))
    }

    /// Independently reconstruct a proposed calculated fee event from this
    /// persisted predecessor. This checks the monetary transition, not the
    /// caller's authority to calculate a particular live account.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent receipts, stale clocks, duplicate balances
    /// or margins, changed reservations and any unrelated monetary change.
    pub fn validate_deferred_fee_event(&self, proposed: &AccountState) -> anyhow::Result<()> {
        let prior = self
            .last_event()
            .ok_or_else(|| anyhow::anyhow!("missing fee settlement predecessor"))?;
        anyhow::ensure!(
            !proposed.is_reported
                && proposed.account_id == self.id()
                && proposed.account_type == prior.account_type
                && proposed.base_currency == self.base_currency()
                && proposed.event_id != prior.event_id
                && proposed.ts_event == proposed.ts_init
                && proposed.ts_event >= prior.ts_event
                && proposed.ts_init >= prior.ts_init,
            "invalid fee settlement account identity or clock"
        );

        let info = proposed
            .info
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("missing fee settlement metadata"))?;
        let (key, fee): (String, Money) = serde_json::from_value(
            info.get("execution.deferred_fee.v1")
                .ok_or_else(|| anyhow::anyhow!("missing fee settlement receipt"))?
                .clone(),
        )?;
        let mut reference = self.clone();
        // Recovered account events do not retain runtime calculation policy.
        // Set it on this disposable verifier only, never on the live account.
        reference.set_calculate_account_state(true);
        let expected = reference
            .settle_deferred_commission(&key, fee, proposed.ts_init)?
            .ok_or_else(|| anyhow::anyhow!("fee already posted in predecessor"))?;
        anyhow::ensure!(
            serde_json::to_value(&expected.info)? == serde_json::to_value(&proposed.info)?,
            "fee settlement metadata or predecessor anchor mismatch"
        );

        let balances: std::collections::HashSet<_> = proposed
            .balances
            .iter()
            .map(|balance| balance.currency)
            .collect();
        let margins: std::collections::HashSet<_> = proposed
            .margins
            .iter()
            .map(|margin| (margin.instrument_id, margin.currency))
            .collect();
        anyhow::ensure!(
            balances.len() == proposed.balances.len() && margins.len() == proposed.margins.len(),
            "duplicate fee settlement balance or margin"
        );
        anyhow::ensure!(
            expected.has_same_balances_and_margins(proposed),
            "fee settlement changes balances or margins beyond the exact commission"
        );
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

        anyhow::ensure!(
            correction_receipt(init_event)?.is_none(),
            "fee correction history lacks its original account predecessor"
        );
        let mut account = Self::from_state_checked(init_event.clone())?;
        account.restore_deferred_fee_evidence(init_event)?;

        for event in remaining_events {
            if correction_receipt(event)?.is_some() {
                // Validate before applying the already calculated balance
                // snapshot. Restore receipt indexes, never debit it again.
                let plan = account.validate_execution_fee_correction_event(event)?;
                Account::apply(&mut account, event.clone())?;
                account.restore_execution_fee_correction(&plan)?;
            } else {
                account.apply(event.clone())?;
                account.restore_deferred_fee_evidence(event)?;
            }
        }

        Ok(account)
    }

    fn restore_execution_fee_correction(
        &mut self,
        plan: &PreparedExecutionFeeAccountCorrection,
    ) -> anyhow::Result<()> {
        let base = match self {
            Self::Cash(account) => &mut account.base,
            Self::Margin(account) => &mut account.base,
            _ => anyhow::bail!("unsupported restored fee correction account"),
        };

        for change in &plan.draft.changes {
            let key = deferred_execution_fee_key(plan.draft.instrument_id, change.trade_id);
            base.deferred_commission_postings
                .insert(key, change.corrected);
        }

        for change in &plan.balances {
            base.commissions.insert(
                change.corrected_balance.currency,
                change.corrected_commission_total,
            );
        }
        Ok(())
    }

    // The account event already contains the resulting balances. Restore
    // evidence and commission totals only; never debit that balance again.
    fn restore_deferred_fee_evidence(&mut self, event: &AccountState) -> anyhow::Result<()> {
        let Some(value) = event
            .info
            .as_ref()
            .and_then(|info| info.get("execution.deferred_fee.v1"))
        else {
            return Ok(());
        };
        anyhow::ensure!(
            !event.is_reported,
            "reported account event contains local fee posting"
        );
        let (key, fee): (String, Money) = serde_json::from_value(value.clone())?;
        anyhow::ensure!(
            !key.is_empty() && key.len() <= 4096,
            "invalid restored fee identity"
        );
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
        identifiers::{AccountId, ClientId, ClientOrderId, InstrumentId, TradeId},
        reports::{ExecutionFeeChange, ExecutionFeeCorrectionDraft, deferred_execution_fee_key},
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
    fn test_deferred_commission_event_replay_does_not_debit_again(
        cash_account_state: AccountState,
    ) {
        let currency = cash_account_state.balances[0].currency;
        let fee = Money::new(1.25, currency);
        let initial = cash_account_state.balances[0];
        let mut account = AccountAny::try_from_state(cash_account_state).unwrap();
        account.set_calculate_account_state(true);
        let state = account
            .settle_deferred_commission("trade-1", fee, UnixNanos::default())
            .unwrap()
            .unwrap();
        assert!(
            account
                .settle_deferred_commission("trade-1", fee, UnixNanos::default())
                .unwrap()
                .is_none()
        );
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
        assert!(
            restored
                .settle_deferred_commission("trade-1", fee, UnixNanos::default())
                .unwrap()
                .is_none()
        );
        assert_eq!(restored.last_event().unwrap().event_id, state.event_id);
        let before = restored.balances();
        assert!(
            restored
                .settle_deferred_commission(
                    "trade-1",
                    Money::new(2.0, currency),
                    UnixNanos::default(),
                )
                .is_err()
        );
        assert_eq!(restored.balances(), before);
        assert_eq!(restored.deferred_commission_posting("trade-1"), Some(fee));
    }

    #[rstest]
    fn test_prepare_final_fee_account_correction_is_netted_and_read_only(
        cash_account_state: AccountState,
    ) {
        let currency = cash_account_state.balances[0].currency;
        let mut account = AccountAny::try_from_state(cash_account_state).unwrap();
        account.set_calculate_account_state(true);
        let instrument_id = InstrumentId::from("AUDUSD.SIM");
        let first = TradeId::from("A");
        let second = TradeId::from("B");
        let money = |value| Money::new(value, currency);
        let first_key = deferred_execution_fee_key(instrument_id, first);
        let second_key = deferred_execution_fee_key(instrument_id, second);
        account
            .settle_deferred_commission(&first_key, money(1.0), UnixNanos::from(1))
            .unwrap()
            .unwrap();
        account
            .settle_deferred_commission(&second_key, money(4.0), UnixNanos::from(2))
            .unwrap()
            .unwrap();
        let draft = ExecutionFeeCorrectionDraft {
            client_id: ClientId::from("SIM"),
            account_id: account.id(),
            instrument_id,
            client_order_id: ClientOrderId::from("O-FEE"),
            evidence_sha256: "a".repeat(64),
            verified_at: UnixNanos::from(3),
            changes: vec![
                ExecutionFeeChange {
                    trade_id: first,
                    previous: money(1.0),
                    corrected: money(4.0),
                },
                ExecutionFeeChange {
                    trade_id: second,
                    previous: money(4.0),
                    corrected: money(2.0),
                },
            ],
        };
        let before = account.balances();
        let event_count = account.events().len();
        let prepared = account
            .prepare_execution_fee_account_correction(&draft)
            .unwrap();
        assert_eq!(
            prepared.previous_event_id,
            account.last_event().unwrap().event_id
        );
        assert_eq!(prepared.balances.len(), 1);
        let change = &prepared.balances[0];
        let prior = before.get(&currency).unwrap();
        assert_eq!(change.previous_balance, *prior);
        assert_eq!(
            change.corrected_balance.total,
            prior.total.checked_sub(money(1.0)).unwrap()
        );
        assert_eq!(
            change.corrected_balance.free,
            prior.free.checked_sub(money(1.0)).unwrap()
        );
        assert_eq!(change.corrected_balance.locked, prior.locked);
        assert_eq!(change.previous_commission_total, Some(money(5.0)));
        assert_eq!(change.corrected_commission_total, money(6.0));
        account
            .validate_prepared_execution_fee_account_correction(&prepared)
            .unwrap();
        assert_eq!(
            account
                .prepare_execution_fee_account_correction(&draft)
                .unwrap(),
            prepared
        );

        let mut zero_net = draft.clone();
        zero_net.changes[1].corrected = money(1.0);
        let zero = account
            .prepare_execution_fee_account_correction(&zero_net)
            .unwrap();
        assert_eq!(zero.balances[0].corrected_balance, *prior);
        assert_eq!(zero.balances[0].corrected_commission_total, money(5.0));

        let mut refund = draft.clone();
        refund.changes.remove(0);
        let refunded = account
            .prepare_execution_fee_account_correction(&refund)
            .unwrap();
        assert_eq!(
            refunded.balances[0].corrected_balance.total,
            prior.total.checked_add(money(2.0)).unwrap()
        );

        let mut stale = draft.clone();
        stale.changes[1].previous = money(3.0);
        assert!(
            account
                .prepare_execution_fee_account_correction(&stale)
                .is_err()
        );
        let mut unknown = draft.clone();
        unknown.changes[1].trade_id = TradeId::from("Z");
        assert!(
            account
                .prepare_execution_fee_account_correction(&unknown)
                .is_err()
        );
        let mut foreign = draft.clone();
        foreign.account_id = AccountId::from("OTHER-001");
        assert!(
            account
                .prepare_execution_fee_account_correction(&foreign)
                .is_err()
        );
        let mut too_large = draft.clone();
        too_large.changes.truncate(1);
        too_large.changes[0].corrected = prior.free.checked_add(money(2.0)).unwrap();
        assert!(
            account
                .prepare_execution_fee_account_correction(&too_large)
                .is_err()
        );
        let mut forged = prepared.clone();
        forged.balances[0].corrected_commission_total = money(99.0);
        assert!(
            account
                .validate_prepared_execution_fee_account_correction(&forged)
                .is_err()
        );

        assert_eq!(account.balances(), before);
        assert_eq!(account.events().len(), event_count);
        assert_eq!(
            account.deferred_commission_posting(&first_key),
            Some(money(1.0))
        );
        assert_eq!(
            account.deferred_commission_posting(&second_key),
            Some(money(4.0))
        );

        // Even an unrelated intervening account event invalidates the anchor.
        let mut later = account.last_event().unwrap();
        later.info = None;
        later.event_id = UUID4::new();
        later.ts_event = UnixNanos::from(4);
        later.ts_init = later.ts_event;
        account.apply(later).unwrap();
        assert!(
            account
                .validate_prepared_execution_fee_account_correction(&prepared)
                .is_err()
        );
        account.set_calculate_account_state(false);
        assert!(
            account
                .prepare_execution_fee_account_correction(&draft)
                .is_err()
        );
    }

    #[rstest]
    fn test_explicit_fee_correction_receipt_recovery_is_exact_and_append_only(
        cash_account_state: AccountState,
    ) {
        let currency = cash_account_state.balances[0].currency;
        let money = |value| Money::new(value, currency);
        let mut account = AccountAny::try_from_state(cash_account_state).unwrap();
        account.set_calculate_account_state(true);
        let instrument_id = InstrumentId::from("AUDUSD.SIM");
        let trade_id = TradeId::from("T-CORRECT");
        let key = deferred_execution_fee_key(instrument_id, trade_id);
        account
            .settle_deferred_commission(&key, money(5.0), UnixNanos::from(1))
            .unwrap()
            .unwrap();
        let draft = ExecutionFeeCorrectionDraft {
            client_id: ClientId::from("SIM"),
            account_id: account.id(),
            instrument_id,
            client_order_id: ClientOrderId::from("O-CORRECT"),
            evidence_sha256: "a".repeat(64),
            verified_at: UnixNanos::from(2),
            changes: vec![ExecutionFeeChange {
                trade_id,
                previous: money(5.0),
                corrected: money(8.0),
            }],
        };
        let before = *account.balance(Some(currency)).unwrap();
        assert!(
            account
                .prepare_execution_fee_correction_event(&draft, UnixNanos::from(1))
                .is_err()
        );
        let event = account
            .prepare_execution_fee_correction_event(&draft, UnixNanos::from(2))
            .unwrap();
        account
            .validate_execution_fee_correction_event(&event)
            .unwrap();
        assert!(account.apply(event.clone()).is_err());
        assert_eq!(*account.balance(Some(currency)).unwrap(), before);
        assert_eq!(account.deferred_commission_posting(&key), Some(money(5.0)));

        let mut history = account.events();
        history.push(event.clone());
        let persisted: Vec<AccountState> =
            serde_json::from_str(&serde_json::to_string(&history).unwrap()).unwrap();
        let mut restored = AccountAny::from_events(&persisted).unwrap();
        assert_eq!(
            restored.balance(Some(currency)).unwrap().total,
            before.total.checked_sub(money(3.0)).unwrap()
        );
        assert_eq!(
            restored.balance(Some(currency)).unwrap().free,
            before.free.checked_sub(money(3.0)).unwrap()
        );
        assert_eq!(
            restored.balance(Some(currency)).unwrap().locked,
            before.locked
        );
        assert_eq!(restored.deferred_commission_posting(&key), Some(money(8.0)));
        assert!(
            restored
                .validate_execution_fee_correction_event(&event)
                .is_err()
        );
        assert!(AccountAny::from_events(std::slice::from_ref(&event)).is_err());
        let mut duplicated = persisted.clone();
        duplicated.push(event.clone());
        assert!(AccountAny::from_events(&duplicated).is_err());

        let mut forged = persisted;
        forged.last_mut().unwrap().balances[0] = before;
        assert!(AccountAny::from_events(&forged).is_err());
        let mut foreign = event;
        foreign.is_reported = true;
        assert!(
            account
                .validate_execution_fee_correction_event(&foreign)
                .is_err()
        );

        // Reversing the fee under fresh evidence does not release the identity
        // of the previously committed correction for another use.
        restored.set_calculate_account_state(true);
        let mut reversal = draft.clone();
        reversal.evidence_sha256 = "b".repeat(64);
        reversal.verified_at = UnixNanos::from(3);
        reversal.changes[0].previous = money(8.0);
        reversal.changes[0].corrected = money(5.0);
        history.push(
            restored
                .prepare_execution_fee_correction_event(&reversal, UnixNanos::from(3))
                .unwrap(),
        );
        let mut reversed = AccountAny::from_events(&history).unwrap();
        assert_eq!(*reversed.balance(Some(currency)).unwrap(), before);
        assert_eq!(reversed.deferred_commission_posting(&key), Some(money(5.0)));
        reversed.set_calculate_account_state(true);
        assert!(
            reversed
                .prepare_execution_fee_correction_event(&draft, UnixNanos::from(4))
                .is_err()
        );

        let mut latest = reversed.last_event().unwrap();
        latest.info = None;
        latest.event_id = UUID4::new();
        latest.ts_init = UnixNanos::from(4);
        latest.ts_event = latest.ts_init;
        reversed.apply(latest).unwrap();
        Account::purge_account_events(&mut reversed, UnixNanos::from(5), 0);
        let replayed = AccountAny::from_events(&reversed.events()).unwrap();
        assert_eq!(replayed.balances(), reversed.balances());
        assert_eq!(replayed.deferred_commission_posting(&key), Some(money(5.0)));
    }

    #[rstest::rstest]
    fn test_deferred_fee_event_rejects_unrelated_monetary_changes() {
        let mut initial = cash_account_state_multi();
        initial.ts_event = UnixNanos::from(1);
        initial.ts_init = initial.ts_event;
        let currency = initial.balances[0].currency;
        let prior = AccountAny::from_events(&[initial]).unwrap();
        let fee = Money::new(0.25, currency);
        let mut calculated = prior.clone();
        calculated.set_calculate_account_state(true);
        let event = calculated
            .settle_deferred_commission("trade-exact", fee, UnixNanos::from(2))
            .unwrap()
            .unwrap();
        prior.validate_deferred_fee_event(&event).unwrap();
        assert!(calculated.validate_deferred_fee_event(&event).is_err());

        let mut duplicate = event.clone();
        duplicate.balances.push(duplicate.balances[0]);
        assert!(prior.validate_deferred_fee_event(&duplicate).is_err());
        let mut missing = event.clone();
        missing.balances.pop();
        assert!(prior.validate_deferred_fee_event(&missing).is_err());
        let mut wrong = event.clone();
        let other = wrong
            .balances
            .iter_mut()
            .find(|b| b.currency != currency)
            .unwrap();
        let delta = Money::new(1.0, other.currency);
        other.total = other.total.checked_add(delta).unwrap();
        other.free = other.free.checked_add(delta).unwrap();
        assert!(prior.validate_deferred_fee_event(&wrong).is_err());

        let mut wrong = event.clone();
        let balance = wrong
            .balances
            .iter_mut()
            .find(|b| b.currency == currency)
            .unwrap();
        balance.total = balance.total.checked_sub(fee).unwrap();
        balance.free = balance.free.checked_sub(fee).unwrap();
        assert!(prior.validate_deferred_fee_event(&wrong).is_err());
        let mut wrong = event.clone();
        let balance = wrong
            .balances
            .iter_mut()
            .find(|b| b.currency == currency)
            .unwrap();
        balance.locked = balance.locked.checked_add(fee).unwrap();
        balance.free = balance.free.checked_sub(fee).unwrap();
        assert!(prior.validate_deferred_fee_event(&wrong).is_err());

        let mut stale = event;
        stale.ts_event = UnixNanos::default();
        stale.ts_init = stale.ts_event;
        assert!(prior.validate_deferred_fee_event(&stale).is_err());

        for fee in [Money::zero(currency), Money::new(-0.25, currency)] {
            let mut reference = prior.clone();
            reference.set_calculate_account_state(true);
            let event = reference
                .settle_deferred_commission("trade-signed", fee, UnixNanos::from(2))
                .unwrap()
                .unwrap();
            prior.validate_deferred_fee_event(&event).unwrap();
        }
    }

    #[rstest]
    fn test_deferred_fee_receipt_survives_account_event_pruning(cash_account_state: AccountState) {
        let currency = cash_account_state.balances[0].currency;
        let mut account = AccountAny::try_from_state(cash_account_state).unwrap();
        account.set_calculate_account_state(true);
        let fee = Money::new(1.25, currency);
        account
            .settle_deferred_commission("trade-pruned", fee, UnixNanos::from(1))
            .unwrap()
            .unwrap();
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
        assert_eq!(
            restored.deferred_commission_posting("trade-pruned"),
            Some(fee)
        );
        assert_eq!(restored.balances(), account.balances());
        restored.set_calculate_account_state(true);
        assert!(
            restored
                .settle_deferred_commission("trade-pruned", fee, UnixNanos::from(4),)
                .unwrap()
                .is_none()
        );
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

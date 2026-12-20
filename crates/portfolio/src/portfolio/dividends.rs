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

//! Settled distributions from the simulation module's acknowledged claim ledger.

use std::collections::BTreeMap;

use anyhow::Context;
use nautilus_model::{
    accounts::Account,
    financial::{CashAuthority, FinancialProjection, RightKind},
    identifiers::{AccountId, InstrumentId},
    types::Money,
};
use rust_decimal::Decimal;

use super::Portfolio;

#[derive(Debug, PartialEq)]
pub(super) struct DividendIncome {
    dataset: String,
    revision: u64,
    payments: BTreeMap<InstrumentId, Money>,
    net: Money,
}

impl DividendIncome {
    pub(super) fn amount(&self, instrument: Option<InstrumentId>) -> Option<Money> {
        match instrument {
            Some(id) => self.payments.get(&id).copied(),
            None => (!self.payments.is_empty()).then_some(self.net),
        }
    }
}

impl Portfolio {
    /// Register an empty dividend ledger at startup or publish a cumulative
    /// projection after the exchange has acknowledged the cash adjustment.
    /// This updates realized income without changing trades or wallet balances.
    ///
    /// # Errors
    /// Returns an error if the ledger has a different owner, stale revision,
    /// invalid payments or a cash total inconsistent with the settled claims.
    pub fn sync_calculated_dividends(
        &self,
        account_id: AccountId,
        projection: &FinancialProjection,
    ) -> anyhow::Result<()> {
        let cache = self.cache.borrow();
        let account = cache
            .account_ref(&account_id)
            .context("dividend account missing")?;
        let currency = account
            .base_currency()
            .context("missing dividend base currency")?;
        let scope = projection.scope();
        let revision = projection.revision();
        let now = self.clock.borrow().timestamp_ns();
        anyhow::ensure!(
            account.is_cash_account()
                && account.calculated_account_state()
                && projection.cash_authority() == CashAuthority::Calculated
                && scope.environment == "backtest"
                && scope.account == account_id.as_str()
                && projection.last_effective().is_none_or(|at| at <= now),
            "invalid calculated dividend account or observation"
        );
        let mut state = self.inner.borrow_mut();
        let prior = state.calculated_dividends.get(&account_id);
        anyhow::ensure!(
            !state.mixed_snapshot_accounts.contains(&account_id)
                && !state.bond_snapshot_accounts.contains(&account_id)
                && match prior {
                    None => revision == 0,
                    Some(income) =>
                        revision > 0
                            && revision >= income.revision
                            && income.dataset == scope.dataset,
                },
            "duplicate, missing or stale dividend schedule"
        );

        let mut payments = BTreeMap::new();
        let mut net = Money::zero(currency);
        let mut nanos = 0_i128;

        for (_, claim) in projection.claims() {
            anyhow::ensure!(
                claim.kind() == RightKind::Dividend
                    && claim.instrument().venue == account_id.get_issuer()
                    && claim.currency() == currency,
                "dividend claim scope mismatch"
            );

            if !claim.settled() || claim.realized() == 0 {
                continue;
            }
            let amount = claim.realized();
            nanos = nanos
                .checked_add(amount)
                .context("dividend income overflow")?;
            let money =
                Money::from_decimal_exact(Decimal::try_from_i128_with_scale(amount, 9)?, currency)?;
            let total = payments
                .entry(claim.instrument())
                .or_insert_with(|| Money::zero(currency));
            *total = total
                .checked_add(money)
                .context("instrument dividend overflow")?;
            net = net.checked_add(money).context("dividend total overflow")?;
        }
        anyhow::ensure!(
            projection.balance(currency) == Some(nanos),
            "dividend wallet differs from settled claims"
        );
        let next = DividendIncome {
            dataset: scope.dataset.clone(),
            revision,
            payments,
            net,
        };

        if let Some(prior) = prior
            && prior.revision == revision
        {
            anyhow::ensure!(prior == &next, "conflicting dividend revision");
            return Ok(());
        }
        state.calculated_dividends.insert(account_id, next);
        Ok(())
    }
}

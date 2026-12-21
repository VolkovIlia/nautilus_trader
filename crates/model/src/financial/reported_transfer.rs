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

//! Cumulative external capital in a broker-reported base currency wallet.

use anyhow::Context;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{enums::AccountType, events::AccountState, identifiers::AccountId, types::Money};

/// A checked cumulative sum of external transfers already included in the wallet.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ReportedCashTransfers {
    pub observed_at: UnixNanos,
    pub total: Money,
}

impl ReportedCashTransfers {
    /// Metadata retained on each reconciled account statement.
    pub const KEY: &'static str = "nautilus.reported_transfers.v1";

    /// Encode a complete signed transfer balance in base currency nanounits.
    ///
    /// # Errors
    /// Returns an error if the reported wallet is invalid or the total is inexact.
    pub fn encode(event: &AccountState, total_nanos: i128) -> anyhow::Result<Value> {
        let currency = event.base_currency.context("missing transfer currency")?;
        let value = json!({
            "account": event.account_id,
            "currency": currency.code.as_str(),
            "observed_at": event.ts_event,
            "total_nanos": total_nanos.to_string(),
        });
        Self::decode(event, &value)?;
        Ok(value)
    }

    /// Returns the external capital included at this observation, if present.
    ///
    /// # Errors
    /// Returns an error if a statement has a foreign owner, invalid clock or invalid amount.
    pub fn resolve(event: &AccountState) -> anyhow::Result<Option<Self>> {
        event
            .info
            .as_ref()
            .and_then(|info| info.get(Self::KEY))
            .map(|value| Self::decode(event, value))
            .transpose()
    }

    /// Whether this history contains any broker funding statements.
    #[must_use]
    pub fn present(events: &[AccountState]) -> bool {
        events.iter().any(|event| {
            event
                .info
                .as_ref()
                .is_some_and(|info| info.contains_key(Self::KEY))
        })
    }

    /// Returns event indices and signed changes since the opening statement.
    /// The caller must first establish that this history reports transfers.
    ///
    /// # Errors
    /// Returns an error if statements are incomplete, inconsistent or out of range.
    pub fn changes(
        account_id: AccountId,
        events: &[AccountState],
    ) -> anyhow::Result<Vec<(usize, Money)>> {
        let mut previous: Option<Self> = None;
        let mut changes = Vec::new();

        for (index, event) in events.iter().enumerate() {
            let Some(statement) = Self::resolve(event)? else {
                anyhow::ensure!(
                    index != 0 && (!event.is_reported || event.balances.is_empty()),
                    "missing funding statement"
                );
                continue;
            };
            anyhow::ensure!(event.account_id == account_id, "foreign funding statement");
            if let Some(prior) = previous {
                anyhow::ensure!(
                    statement.observed_at >= prior.observed_at
                        && statement.total.currency == prior.total.currency,
                    "inconsistent funding statement"
                );
                let delta = statement
                    .total
                    .checked_sub(prior.total)
                    .context("external cash change overflow")?;

                if !delta.is_zero() {
                    changes.push((index, delta));
                }
            }
            previous = Some(statement);
        }
        Ok(changes)
    }

    fn decode(event: &AccountState, value: &Value) -> anyhow::Result<Self> {
        let currency = event.base_currency.context("missing transfer currency")?;
        let observed_at = UnixNanos::from(
            value["observed_at"]
                .as_u64()
                .context("missing transfer observation")?,
        );
        // Reserving collateral does not change external capital. A single
        // reported base wallet can still prove transfers while funds are locked.
        let collateralized = event.is_reported
            && event.account_type == AccountType::Margin
            && event.margins.is_empty()
            && matches!(event.balances.as_slice(), [wallet]
                if wallet.currency == currency && wallet.locked.is_positive()
                    && !wallet.free.is_negative()
                    && wallet.locked.checked_add(wallet.free) == Some(wallet.total));
        anyhow::ensure!(
            (super::reports_cash_inventory(event) || collateralized)
                && value["account"] == event.account_id.to_string()
                && value["currency"] == currency.code.as_str()
                && observed_at <= event.ts_event,
            "invalid reported cash transfer scope"
        );
        let nanos = value["total_nanos"]
            .as_str()
            .context("missing external cash total")?
            .parse::<i128>()?;
        let total =
            Money::from_decimal_exact(Decimal::try_from_i128_with_scale(nanos, 9)?, currency)?;
        Ok(Self { observed_at, total })
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::Params;
    use rstest::rstest;

    use super::*;
    use crate::events::account::stubs::cash_account_state;

    #[rstest]
    fn reported_transfers_ignore_collateral_changes_in_one_base_wallet() {
        let mut state = cash_account_state();
        state.account_type = AccountType::Margin;
        let total = Money::from("100 RUB");
        state.base_currency = Some(total.currency);
        state.balances = vec![
            crate::types::AccountBalance::new_checked(
                total,
                Money::from("40 RUB"),
                Money::from("60 RUB"),
            )
            .unwrap(),
        ];
        let value = ReportedCashTransfers::encode(&state, 100_000_000_000).unwrap();
        state.info = Some(Params::new(
            [(ReportedCashTransfers::KEY.to_owned(), value)].into(),
        ));
        let mut released = state.clone();
        released.balances[0] =
            crate::types::AccountBalance::new_checked(total, Money::zero(total.currency), total)
                .unwrap();
        assert!(
            ReportedCashTransfers::changes(state.account_id, &[state.clone(), released])
                .unwrap()
                .is_empty()
        );
        state.balances.push(state.balances[0]);
        assert!(ReportedCashTransfers::resolve(&state).is_err());
    }

    #[rstest]
    fn reported_transfer_statement_rejects_foreign_or_invalid_metadata() {
        let mut state = cash_account_state();
        assert_eq!(ReportedCashTransfers::resolve(&state).unwrap(), None);
        let value = ReportedCashTransfers::encode(&state, -1).unwrap();
        let key = ReportedCashTransfers::KEY.to_owned();
        state.info = Some(Params::new([(key.clone(), value.clone())].into()));
        let resolved = ReportedCashTransfers::resolve(&state).unwrap().unwrap();
        assert_eq!(resolved.total.as_decimal(), Decimal::new(-1, 9));

        for (field, invalid) in [
            ("account", json!("FOREIGN-001")),
            ("currency", json!("EUR")),
            ("observed_at", json!(1)),
            ("total_nanos", json!("0.001")),
            ("total_nanos", json!(1)),
            ("total_nanos", json!(i128::MAX.to_string())),
        ] {
            let mut changed = value.clone();
            changed[field] = invalid;
            state.info = Some(Params::new([(key.clone(), changed)].into()));
            assert!(ReportedCashTransfers::resolve(&state).is_err());
        }
        state.is_reported = false;
        assert!(ReportedCashTransfers::encode(&state, 0).is_err());
    }
}

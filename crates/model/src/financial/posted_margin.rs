// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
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

//! Cumulative derivative payments already reflected in an account wallet.

use std::collections::BTreeMap;

use anyhow::Context;
use nautilus_core::UnixNanos;
use serde_json::{Value, json};

use crate::{
    enums::AccountType,
    events::AccountState,
    identifiers::{AccountId, InstrumentId},
    types::Currency,
};

/// Exact signed cash from variation margin postings. Collateral, commissions
/// and changes in unrealized profit do not contribute to these amounts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostedVariationMargin {
    unallocated: i128,
    attributed: BTreeMap<InstrumentId, i128>,
}

impl PostedVariationMargin {
    /// Key for a complete cumulative statement on an account event.
    pub const KEY: &'static str = "nautilus.posted_variation_margin.v1";

    /// Add a verified clearing payment without assigning unscoped cash to a contract.
    ///
    /// # Errors
    /// Returns an error if accumulation exceeds the signed nanounit range.
    pub fn record(
        &mut self,
        instrument: Option<InstrumentId>,
        amount_nanos: i128,
    ) -> anyhow::Result<()> {
        let amount = match instrument {
            Some(id) => self.attributed.entry(id).or_default(),
            None => &mut self.unallocated,
        };
        *amount = amount
            .checked_add(amount_nanos)
            .context("variation margin overflow")?;
        Ok(())
    }

    /// Return the account total or the amount explicitly attributed to one instrument.
    /// Missing attribution and arithmetic overflow both return no value.
    #[must_use]
    pub fn amount_nanos(&self, instrument: Option<InstrumentId>) -> Option<i128> {
        if let Some(id) = instrument {
            return self.attributed.get(&id).copied();
        }
        self.attributed
            .values()
            .try_fold(self.unallocated, |sum, amount| sum.checked_add(*amount))
    }

    /// Bind the statement to the account, currency and observation timestamp.
    #[must_use]
    pub fn encode(&self, account: AccountId, currency: Currency, at: UnixNanos) -> Value {
        json!({
            "account": account,
            "currency": currency.code.as_str(),
            "observed_at": at,
            "unallocated_nanos": self.unallocated.to_string(),
            "instruments": encode_amounts(&self.attributed),
        })
    }

    /// Validate the statement against the wallet and the portfolio clock.
    #[must_use]
    pub fn resolve(event: &AccountState, now: UnixNanos) -> Option<(Currency, Self)> {
        let value = event.info.as_ref()?.get(Self::KEY)?;
        if event.account_type != AccountType::Margin {
            return None;
        }
        let currency = statement_currency(event, value, now)?;
        let result = Self {
            unallocated: value["unallocated_nanos"].as_str()?.parse().ok()?,
            attributed: parse_amounts(value)?,
        };
        result.amount_nanos(None)?;
        Some((currency, result))
    }
}

/// Signed cash at option settlement before fees. For margined options
/// this excludes the clearing basis already settled or carried into expiry.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostedOptionCash {
    amounts: BTreeMap<InstrumentId, i128>,
}

impl PostedOptionCash {
    /// Key for cumulative option cash settlement by instrument.
    pub const KEY: &'static str = "nautilus.posted_option_cash.v1";

    /// Add a confirmed settlement, retaining explicit zero payments.
    ///
    /// # Errors
    /// Returns an error if the signed amount exceeds the nanounit range.
    pub fn record(&mut self, instrument: InstrumentId, amount_nanos: i128) -> anyhow::Result<()> {
        let amount = self.amounts.entry(instrument).or_default();
        *amount = amount
            .checked_add(amount_nanos)
            .context("option settlement overflow")?;
        Ok(())
    }

    /// Return the signed sum for a settled contract, including explicit zero.
    #[must_use]
    pub fn amount_nanos(&self, instrument: InstrumentId) -> Option<i128> {
        self.amounts.get(&instrument).copied()
    }

    /// Bind the statement to its source wallet and observation.
    #[must_use]
    pub fn encode(&self, account: AccountId, currency: Currency, at: UnixNanos) -> Value {
        json!({
            "account": account,
            "currency": currency.code.as_str(),
            "observed_at": at,
            "instruments": encode_amounts(&self.amounts),
        })
    }

    /// Validate the complete cash settlement statement against the reported wallet.
    #[must_use]
    pub fn resolve(event: &AccountState, now: UnixNanos) -> Option<(Currency, Self)> {
        if !matches!(event.account_type, AccountType::Margin | AccountType::Cash) {
            return None;
        }
        let value = event.info.as_ref()?.get(Self::KEY)?;
        let currency = statement_currency(event, value, now)?;
        Some((
            currency,
            Self {
                amounts: parse_amounts(value)?,
            },
        ))
    }
}

fn encode_amounts(amounts: &BTreeMap<InstrumentId, i128>) -> BTreeMap<String, String> {
    amounts
        .iter()
        .map(|(id, amount)| (id.to_string(), amount.to_string()))
        .collect()
}

fn parse_amounts(value: &Value) -> Option<BTreeMap<InstrumentId, i128>> {
    let mut amounts = BTreeMap::new();

    for (key, amount) in value["instruments"].as_object()? {
        let id = key.parse::<InstrumentId>().ok()?;
        if id.to_string() != *key {
            return None;
        }
        amounts.insert(id, amount.as_str()?.parse().ok()?);
    }
    Some(amounts)
}

fn statement_currency(event: &AccountState, value: &Value, now: UnixNanos) -> Option<Currency> {
    let currency = event
        .balances
        .iter()
        .find(|wallet| value["currency"] == wallet.currency.code.as_str())?
        .currency;

    if !event.is_reported
        || event.ts_event > event.ts_init
        || event.ts_event > now
        || value["account"] != event.account_id.to_string()
        || event.base_currency.is_some_and(|base| base != currency)
        || value["observed_at"].as_u64()? != event.ts_event.as_u64()
        || event
            .balances
            .iter()
            .filter(|wallet| wallet.currency == currency)
            .count()
            != 1
    {
        return None;
    }
    Some(currency)
}

#[cfg(test)]
mod tests {
    use nautilus_core::{Params, UUID4};
    use rstest::rstest;

    use super::*;
    use crate::types::{AccountBalance, Money};

    #[rstest]
    fn posted_margin_requires_the_matching_wallet_and_observation() {
        let account = AccountId::from("SIM-001");
        let currency = Currency::RUB();
        let now = UnixNanos::from(20_u64);
        let total = Money::from("100 RUB");
        let wallet = AccountBalance::new(total, Money::zero(currency), total);
        let event = AccountState::new(
            account,
            AccountType::Margin,
            vec![wallet],
            vec![],
            true,
            UUID4::new(),
            now,
            now,
            Some(currency),
        );
        let id = InstrumentId::from("FUT.MOEX");
        let mut statement = PostedVariationMargin::default();
        statement.record(None, 7).unwrap();
        statement.record(Some(id), -31).unwrap();
        statement.record(Some(id), 11).unwrap();
        let row = statement.encode(account, currency, now);
        let attach = |value| {
            event.clone().with_info(Some(Params::new(
                [(PostedVariationMargin::KEY.to_owned(), value)].into(),
            )))
        };
        let state = attach(row.clone());
        assert_eq!(
            PostedVariationMargin::resolve(&state, now),
            Some((currency, statement))
        );
        assert!(PostedVariationMargin::resolve(&state, 19.into()).is_none());
        assert!(PostedVariationMargin::resolve(&event, now).is_none());

        for (field, value) in [
            ("account", json!("SIM-002")),
            ("currency", json!("USD")),
            ("observed_at", json!(19)),
            ("unallocated_nanos", json!(1.5)),
            ("instruments", json!({"bad":"1"})),
            ("instruments", json!({"FUT.MOEX":i128::MAX.to_string()})),
        ] {
            let mut changed = row.clone();
            changed[field] = value;
            assert!(PostedVariationMargin::resolve(&attach(changed), now).is_none());
        }
    }

    #[rstest]
    fn posted_option_cash_preserves_zero_and_rejects_corruption(
        #[values(AccountType::Cash, AccountType::Margin)] kind: AccountType,
    ) {
        let account = AccountId::from("SIM-001");
        let currency = Currency::RUB();
        let now = UnixNanos::from(20_u64);
        let total = Money::from("100 RUB");
        let wallet = AccountBalance::new(total, Money::zero(currency), total);
        let event = AccountState::new(
            account,
            kind,
            vec![wallet],
            vec![],
            true,
            UUID4::new(),
            now,
            now,
            Some(currency),
        );
        let call = InstrumentId::from("CALL.MOEX");
        let put = InstrumentId::from("PUT.MOEX");
        let mut statement = PostedOptionCash::default();
        statement.record(call, 0).unwrap();
        statement.record(put, -16).unwrap();
        statement.record(put, 5).unwrap();
        assert!(statement.record(put, i128::MIN).is_err());
        assert_eq!(statement.amount_nanos(put), Some(-11));
        assert_eq!(statement.amount_nanos(call), Some(0));
        assert_eq!(
            statement.amount_nanos(InstrumentId::from("OTHER.MOEX")),
            None
        );
        let row = statement.encode(account, currency, now);
        let attach = |value| {
            event.clone().with_info(Some(Params::new(
                [(PostedOptionCash::KEY.to_owned(), value)].into(),
            )))
        };
        let state = attach(row.clone());
        assert_eq!(
            PostedOptionCash::resolve(&state, now),
            Some((currency, statement))
        );
        assert!(PostedOptionCash::resolve(&state, 19.into()).is_none());
        assert!(PostedOptionCash::resolve(&event, now).is_none());
        assert!(PostedVariationMargin::resolve(&state, now).is_none());

        for (field, value) in [
            ("account", json!("SIM-002")),
            ("currency", json!("USD")),
            ("observed_at", json!(19)),
            ("instruments", json!({"CALL.MOEX":"0", "PUT.MOEX":"0.5"})),
        ] {
            let mut changed = row.clone();
            changed[field] = value;
            assert!(PostedOptionCash::resolve(&attach(changed), now).is_none());
        }
    }

    #[rstest]
    fn posted_margin_rejects_overflow_without_losing_the_previous_amount() {
        let mut statement = PostedVariationMargin::default();
        statement.record(None, i128::MAX).unwrap();
        assert!(statement.record(None, 1).is_err());
        assert_eq!(statement.amount_nanos(None), Some(i128::MAX));
    }
}

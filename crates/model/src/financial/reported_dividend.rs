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

//! Cumulative settled securities income for a broker-owned cash account.

use std::collections::BTreeMap;

use anyhow::Context;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    events::AccountState,
    identifiers::{InstrumentId, Venue},
    types::{Currency, Money},
};

/// Net cash income already included in the reported wallet. Account-only
/// postings contribute to the venue result without being assigned to a trade.
#[derive(Clone, Debug)]
pub struct ReportedDividendIncome {
    pub venue: Venue,
    pub net: Money,
    instruments: BTreeMap<String, Money>,
}

impl ReportedDividendIncome {
    /// Key in the latest reported account state's information map.
    pub const KEY: &'static str = "nautilus.reported_dividends.v1";

    /// Encode a complete verified history of signed payments in base currency nanounits.
    ///
    /// # Errors
    /// Returns an error if the scope is inconsistent, currency is missing or arithmetic overflows.
    pub fn encode(
        event: &AccountState,
        venue: Venue,
        payments: impl IntoIterator<Item = (Option<InstrumentId>, i128)>,
    ) -> anyhow::Result<Value> {
        let currency = event.base_currency.context("missing dividend currency")?;
        anyhow::ensure!(
            super::reports_security_cash(event),
            "dividends require reported cash"
        );
        let mut amounts = BTreeMap::<String, i128>::new();
        let mut unallocated = 0_i128;

        for (instrument, amount) in payments {
            let item = if let Some(id) = instrument {
                anyhow::ensure!(id.venue == venue, "dividend venue mismatch");
                amounts.entry(id.to_string()).or_default()
            } else {
                &mut unallocated
            };
            *item = item
                .checked_add(amount)
                .context("dividend income overflow")?;
        }
        let amounts: BTreeMap<_, _> = amounts
            .into_iter()
            .map(|(key, value)| (key, value.to_string()))
            .collect();
        let value = json!({
            "account": event.account_id,
            "venue": venue,
            "currency": currency.code.as_str(),
            "observed_at": event.ts_event,
            "unallocated_nanos": unallocated.to_string(),
            "instruments": amounts,
        });
        Self::decode(event, &value, event.ts_event).context("invalid dividend income")?;
        Ok(value)
    }

    /// Validate a cumulative result against its owner and the portfolio clock.
    /// A later mark-only update can carry forward the last verified income.
    #[must_use]
    pub fn resolve(event: &AccountState, now: UnixNanos) -> Option<Self> {
        Self::decode(event, event.info.as_ref()?.get(Self::KEY)?, now)
    }

    fn decode(event: &AccountState, value: &Value, now: UnixNanos) -> Option<Self> {
        let currency = event.base_currency?;
        if !super::reports_security_cash(event)
            || value["account"] != event.account_id.to_string()
            || value["currency"] != currency.code.as_str()
            || value["observed_at"].as_u64()? > event.ts_event.as_u64()
            || event.ts_event > now
        {
            return None;
        }
        let venue = Venue::new_checked(value["venue"].as_str()?).ok()?;
        let mut net = value["unallocated_nanos"].as_str()?.parse::<i128>().ok()?;
        let mut instruments = BTreeMap::new();

        for (id, amount) in value["instruments"].as_object()? {
            let (symbol, exchange) = id.rsplit_once('.')?;
            if symbol.is_empty() || exchange != venue.as_str() {
                return None;
            }
            let amount = amount.as_str()?.parse::<i128>().ok()?;
            net = net.checked_add(amount)?;
            instruments.insert(id.clone(), money(amount, currency)?);
        }
        Some(Self {
            venue,
            net: money(net, currency)?,
            instruments,
        })
    }

    /// Returns the net amount explicitly attributed to this instrument.
    #[must_use]
    pub fn for_instrument(&self, instrument: InstrumentId) -> Option<Money> {
        self.instruments.get(&instrument.to_string()).copied()
    }
}

/// Posted bond income for issues without any execution in the reported history.
/// Issues with executions include their income in the reconciled position instead.
#[derive(Clone, Debug)]
pub struct ReportedBondIncome {
    pub venue: Venue,
    pub net: Money,
    instruments: BTreeMap<String, Money>,
}

impl ReportedBondIncome {
    /// Key for coupon credits without a corresponding position history.
    pub const KEY: &'static str = "nautilus.reported_bond_income.v1";

    /// Encode positive coupon payments attributed to specific issues.
    ///
    /// # Errors
    /// Returns an error if credits are empty or invalid, the account is inconsistent or totals overflow.
    pub fn encode(
        event: &AccountState,
        venue: Venue,
        payments: impl IntoIterator<Item = (InstrumentId, i128)>,
    ) -> anyhow::Result<Value> {
        let mut totals = BTreeMap::<InstrumentId, i128>::new();

        for (instrument, amount) in payments {
            anyhow::ensure!(amount > 0, "nonpositive coupon payment");
            let total = totals.entry(instrument).or_default();
            *total = total
                .checked_add(amount)
                .context("coupon income overflow")?;
        }
        anyhow::ensure!(!totals.is_empty(), "missing coupon payments");
        ReportedDividendIncome::encode(
            event,
            venue,
            totals.into_iter().map(|(id, amount)| (Some(id), amount)),
        )
    }

    /// Check account, currency, time and separation from position-based income.
    #[must_use]
    pub fn resolve(event: &AccountState, now: UnixNanos) -> Option<Self> {
        let info = event.info.as_ref()?;
        let value = info.get(Self::KEY)?;
        let income = ReportedDividendIncome::decode(event, value, now)?;
        if value["unallocated_nanos"] != "0" || income.instruments.is_empty() {
            return None;
        }
        let valuations = info.get(super::ReportedBondValuation::KEY);

        for (id, amount) in &income.instruments {
            if amount.as_decimal() <= Decimal::ZERO {
                return None;
            }

            if let Some(rows) = valuations {
                let overlap = match rows.get("instruments") {
                    Some(map) => map.as_object()?.contains_key(id),
                    None => rows["instrument"].as_str()? == id,
                };

                if overlap {
                    return None;
                }
            }
        }
        Some(Self {
            venue: income.venue,
            net: income.net,
            instruments: income.instruments,
        })
    }

    /// Returns the cumulative credit for an issue without execution history.
    #[must_use]
    pub fn for_instrument(&self, instrument: InstrumentId) -> Option<Money> {
        self.instruments.get(&instrument.to_string()).copied()
    }
}

fn money(nanos: i128, currency: Currency) -> Option<Money> {
    let amount = Decimal::try_from_i128_with_scale(nanos, 9).ok()?;
    Money::from_decimal_exact(amount, currency).ok()
}

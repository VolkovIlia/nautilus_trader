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

//! Cumulative settled dividend income for a broker-owned cash account.

use std::collections::BTreeMap;

use anyhow::Context;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    enums::AccountType,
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
            event.is_reported && event.account_type == AccountType::Cash,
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
        if !event.is_reported
            || event.account_type != AccountType::Cash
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

fn money(nanos: i128, currency: Currency) -> Option<Money> {
    let amount = Decimal::try_from_i128_with_scale(nanos, 9).ok()?;
    Money::from_decimal_exact(amount, currency).ok()
}

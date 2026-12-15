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

//! Dated broker valuations for long-only netted bonds. The cash ledger remains broker-owned.

use nautilus_core::UnixNanos;
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    enums::{AccountType, InstrumentClass},
    events::AccountState,
    identifiers::{AccountId, InstrumentId, TradeId},
    position::Position,
    types::{Currency, Money},
};

/// A reconciled account/instrument cut, including closed cycles and paid income.
/// All money fields use the settlement currency in integer nanounits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReportedBondValuation {
    pub account: AccountId,
    pub instrument: InstrumentId,
    pub currency: Currency,
    pub quantity: Decimal,
    pub last_trade: TradeId,
    pub last_fill_at: UnixNanos,
    pub observed_at: UnixNanos,
    pub valid_until: UnixNanos,
    pub remaining_dirty_basis: i128,
    pub realized_net: i128,
    /// Entire position including accrued interest. Missing marks never imply zero.
    pub dirty_mark: Option<i128>,
    /// Accrued portion of the entire mark. Absent on legacy account events.
    pub accrued_mark: Option<i128>,
}

impl ReportedBondValuation {
    /// Key in the reported account event's information map.
    pub const KEY: &'static str = "nautilus.reported_bond.v1";

    /// Encode exact amounts as strings for JSON, Python and database round trips.
    #[must_use]
    pub fn to_value(self) -> Value {
        json!({
            "account": self.account.to_string(),
            "instrument": self.instrument.to_string(),
            "currency": self.currency.code.as_str(),
            "quantity": self.quantity.to_string(),
            "last_trade": self.last_trade.to_string(),
            "last_fill_at": self.last_fill_at.as_u64(),
            "observed_at": self.observed_at.as_u64(),
            "valid_until": self.valid_until.as_u64(),
            "remaining_dirty_basis": self.remaining_dirty_basis.to_string(),
            "realized_net": self.realized_net.to_string(),
            "dirty_mark": self.dirty_mark.map(|amount| amount.to_string()),
            "accrued_mark": self.accrued_mark.map(|amount| amount.to_string()),
        })
    }

    /// Bind the latest reported state to the actual position, including its last fill.
    /// No identifier from external JSON is interned during lookup.
    #[must_use]
    pub fn resolve(event: &AccountState, position: &Position, now: UnixNanos) -> Option<Self> {
        let value = event.info.as_ref()?.get(Self::KEY)?;
        // Single-issue events from existing journals use a direct row.
        let v = match value.get("instruments") {
            Some(rows) => rows.get(position.instrument_id.to_string())?,
            None => value,
        };
        let last = position.events.last()?;
        let currency = position.settlement_currency;
        let quantity = Decimal::from_str_exact(v["quantity"].as_str()?).ok()?;
        let observed_at = UnixNanos::from(v["observed_at"].as_u64()?);
        let valid_until = UnixNanos::from(v["valid_until"].as_u64()?);
        let remaining_dirty_basis = v["remaining_dirty_basis"].as_str()?.parse::<i128>().ok()?;
        let dirty_mark = match v.get("dirty_mark")? {
            Value::Null => None,
            value => Some(value.as_str()?.parse::<i128>().ok()?),
        };

        let accrued_mark = match v.get("accrued_mark") {
            None | Some(Value::Null) => None,
            Some(value) => Some(value.as_str()?.parse::<i128>().ok()?),
        };

        if !event.is_reported
            || event.account_type != AccountType::Cash
            || event.account_id != position.account_id
            || position.instrument_class != InstrumentClass::Bond
            || v["account"] != event.account_id.to_string()
            || v["instrument"] != position.instrument_id.to_string()
            || v["currency"] != currency.code.as_str()
            || v["last_trade"] != last.trade_id.to_string()
            || v["last_fill_at"].as_u64()? != last.ts_event.as_u64()
            || last.ts_event != position.ts_last
            || last.ts_event > observed_at
            || observed_at != event.ts_event
            || observed_at > now
            || valid_until < observed_at
            || quantity != position.signed_qty
            || quantity < Decimal::ZERO
            || remaining_dirty_basis < 0
            || (quantity.is_zero() != (remaining_dirty_basis == 0))
            || accrued_mark.is_some_and(|accrued| {
                accrued < 0
                    || dirty_mark.is_none_or(|dirty| {
                        if quantity.is_zero() {
                            accrued != 0
                        } else {
                            accrued >= dirty
                        }
                    })
            })
            || dirty_mark.is_some_and(|mark| mark < 0 || quantity.is_zero() != (mark == 0))
        {
            return None;
        }
        Some(Self {
            account: event.account_id,
            instrument: position.instrument_id,
            currency,
            quantity,
            last_trade: last.trade_id,
            last_fill_at: last.ts_event,
            observed_at,
            valid_until,
            remaining_dirty_basis,
            realized_net: v["realized_net"].as_str()?.parse().ok()?,
            accrued_mark: accrued_mark.filter(|_| quantity.is_zero() || now <= valid_until),
            dirty_mark: dirty_mark.filter(|_| quantity.is_zero() || now <= valid_until),
        })
    }

    fn money(self, nanos: i128) -> Option<Money> {
        let decimal = Decimal::try_from_i128_with_scale(nanos, 9).ok()?;
        Money::from_decimal_exact(decimal, self.currency).ok()
    }

    /// Cumulative settled gain including commissions and posted income.
    #[must_use]
    pub fn realized(self) -> Option<Money> {
        self.money(self.realized_net)
    }

    /// Remaining dirty value less historical dirty acquisition cost.
    #[must_use]
    pub fn unrealized(self) -> Option<Money> {
        self.money(self.dirty_mark?.checked_sub(self.remaining_dirty_basis)?)
    }

    /// Total dirty market value for this position.
    #[must_use]
    pub fn market_value(self) -> Option<Money> {
        self.money(self.dirty_mark?)
    }
}

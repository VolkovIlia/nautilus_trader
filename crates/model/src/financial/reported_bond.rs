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

//! Dated broker valuations for long-only netted bonds. The cash ledger remains broker-owned.

use nautilus_core::{UUID4, UnixNanos};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    enums::{InstrumentClass, InstrumentCloseType, OrderSide},
    events::AccountState,
    identifiers::{AccountId, InstrumentId, TradeId},
    position::{Position, PositionReplayEvent},
    types::{Currency, Money},
};

/// Breakdown of the cumulative settled amount in settlement currency nanounits.
/// Each completed cycle carries its ordered execution IDs, close time and net gain.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReportedBondHistory {
    pub income: i128,
    pub open: i128,
    pub closed: Vec<(Vec<TradeId>, UnixNanos, i128)>,
}

/// A fully closed bond trade bound to its native closing execution.
/// The net amount includes accrued interest and fees, excluding separate income.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReportedBondTrade {
    pub opened_at: UnixNanos,
    pub closed_at: UnixNanos,
    pub closing_fill_id: UUID4,
    pub pnl: Money,
}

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

    /// Include the settled trade breakdown in a reported account row.
    #[must_use]
    pub fn to_value_with_trades(self, history: &ReportedBondHistory) -> Value {
        let mut row = self.to_value();
        row["trade_history"] = json!({
            "income": history.income.to_string(),
            "open": history.open.to_string(),
            "closed": history.closed.iter().map(|(ids, at, net)| json!({
                "trades": ids, "at": at.as_u64(), "net": net.to_string(),
            })).collect::<Vec<_>>(),
        });
        row
    }

    fn row(event: &AccountState, instrument: InstrumentId) -> Option<&Value> {
        let value = event.info.as_ref()?.get(Self::KEY)?;
        match value.get("instruments") {
            Some(rows) => rows.get(instrument.to_string()),
            None => Some(value),
        }
    }

    fn verify_close(event: &AccountState, position: &Position, row: &Value) -> Option<()> {
        let last = position.events.last()?;
        let Some(link) = row.get("redemption") else {
            return (!position.is_settled() && last.ts_event == position.ts_last).then_some(());
        };
        let PositionReplayEvent::InstrumentClosed(close) = position.replay_events.last()? else {
            return None;
        };
        let postings = event
            .info
            .as_ref()?
            .get(link["postings"].as_str()?)?
            .as_array()?;
        let mut matches = postings
            .iter()
            .filter(|p| p["operation_id"] == link["operation_id"]);
        let credit = matches.next()?;
        let units = Decimal::from(credit["units"].as_i64()?);
        let nominal = Decimal::from_str_exact(credit["nominal_before"].as_str()?).ok()?;
        let nanos = credit["amount_nanos"].as_str()?.parse::<i128>().ok()?;
        (matches.next().is_none()
            && !link["operation_id"].as_str()?.is_empty()
            && credit["instrument_id"] == position.instrument_id.to_string()
            && credit["ts_event"].as_u64()? == close.ts_event.as_u64()
            && Decimal::from_str_exact(credit["nominal_after"].as_str()?)
                .ok()?
                .is_zero()
            && units > Decimal::ZERO
            && units == position.settled_signed_qty()?
            && nanos > 0
            && nominal.checked_mul(units)? == Decimal::try_from_i128_with_scale(nanos, 9).ok()?
            && position.closing_order_id.is_none()
            && position.ts_closed == Some(close.ts_event)
            && position.ts_last == close.ts_event
            && close.instrument_id == position.instrument_id
            && close.close_type == InstrumentCloseType::ContractExpired
            && close.close_price.as_decimal() == Decimal::ONE_HUNDRED
            && last.ts_event < close.ts_event
            && close.ts_event <= close.ts_init
            && close.ts_init <= event.ts_event)
            .then_some(())
    }

    /// Bind the latest reported state to the actual position, including its last fill.
    /// No identifier from external JSON is interned during lookup.
    #[must_use]
    pub fn resolve(event: &AccountState, position: &Position, now: UnixNanos) -> Option<Self> {
        let v = Self::row(event, position.instrument_id)?;
        Self::verify_close(event, position, v)?;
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

        if !super::reports_security_cash(event)
            || event.account_id != position.account_id
            || position.instrument_class != InstrumentClass::Bond
            || v["account"] != event.account_id.to_string()
            || v["instrument"] != position.instrument_id.to_string()
            || v["currency"] != currency.code.as_str()
            || v["last_trade"] != last.trade_id.to_string()
            || v["last_fill_at"].as_u64()? != last.ts_event.as_u64()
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

    /// Reconcile closed trades against the complete long-only execution history.
    /// Older cuts without a breakdown still support aggregate valuation. A partial,
    /// ambiguous or inconsistent history supplies no individual trade amounts.
    #[must_use]
    pub fn resolve_trades(
        event: &AccountState,
        position: &Position,
        now: UnixNanos,
    ) -> Option<Vec<ReportedBondTrade>> {
        let value = Self::resolve(event, position, now)?;
        let history = Self::row(event, value.instrument)?.get("trade_history")?;
        let mut closes = history["closed"].as_array()?.iter();
        let income = history["income"].as_str()?.parse::<i128>().ok()?;
        let open = history["open"].as_str()?.parse::<i128>().ok()?;
        if (value.quantity.is_zero() && open != 0) || !position.fill_voids.is_empty() {
            return None;
        }
        let mut total = income.checked_add(open)?;
        let mut quantity = Decimal::ZERO;
        let mut trades = Vec::new();
        let mut ids = Vec::new();
        let mut opened_at = None;
        let mut last = None;

        let mut entries = position.replay_events.iter();
        while let Some(entry) = entries.next() {
            let (at, execution) = match entry {
                PositionReplayEvent::Filled(fill) => {
                    if fill.account_id != value.account
                        || fill.instrument_id != value.instrument
                        || fill.last_qty.is_zero()
                        || last.is_some_and(|(at, _)| at > fill.ts_event)
                    {
                        return None;
                    }
                    last = Some((fill.ts_event, fill.trade_id));
                    opened_at.get_or_insert(fill.ts_event);
                    ids.push(fill.trade_id);
                    let qty = fill.last_qty.as_decimal();
                    quantity = match fill.order_side {
                        OrderSide::Buy => quantity.checked_add(qty)?,
                        OrderSide::Sell => quantity.checked_sub(qty)?,
                    };

                    if quantity < Decimal::ZERO {
                        return None;
                    }

                    (fill.ts_event, Some(fill.event_id))
                }
                PositionReplayEvent::InstrumentClosed(close)
                    if entries.len() == 0 && position.settled_signed_qty()? == quantity =>
                {
                    quantity = Decimal::ZERO;
                    (close.ts_event, None)
                }
                _ => return None,
            };

            if quantity.is_zero() {
                let close = closes.next()?;
                let expected = close["trades"].as_array()?;
                if close["at"].as_u64()? != at.as_u64()
                    || expected.len() != ids.len()
                    || !expected
                        .iter()
                        .zip(&ids)
                        .all(|(id, trade)| id.as_str() == Some(trade.as_str()))
                {
                    return None;
                }
                let amount = close["net"].as_str()?.parse::<i128>().ok()?;
                total = total.checked_add(amount)?;

                if let Some(closing_fill_id) = execution {
                    trades.push(ReportedBondTrade {
                        opened_at: opened_at.take()?,
                        closed_at: at,
                        closing_fill_id,
                        pnl: value.money(amount)?,
                    });
                }
                ids.clear();
            }
        }

        (closes.next().is_none()
            && last == Some((value.last_fill_at, value.last_trade))
            && quantity == value.quantity
            && total == value.realized_net)
            .then_some(trades)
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

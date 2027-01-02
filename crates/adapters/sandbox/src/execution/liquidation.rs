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

//! Conservative collateral stop for isolated virtual SPBFUT accounts.

use std::collections::BTreeMap;

use anyhow::Context;
use nautilus_model::{
    accounts::margin_model::{FUTURES_MARGIN_PER_LOT, FUTURES_MARGIN_VALID_THROUGH_NS},
    enums::{MarketStatus, OrderSide},
};

use super::*;

pub(super) const REASON: &str = "Virtual futures account locked after collateral breach";

/// Forced exit state. A partial fill requires a new quote before retrying.
#[derive(Clone, Debug)]
pub(super) struct Liquidation {
    at: UnixNanos,
    attempted: BTreeMap<InstrumentId, UnixNanos>,
}

/// Observed virtual equity and the initial collateral for held contracts only.
/// This is a conservative simulation policy, not a broker maintenance threshold.
#[derive(Clone, Debug, serde::Serialize)]
pub struct FuturesMarginCheck {
    pub equity_rub: Option<Decimal>,
    pub held_margin_rub: Option<Decimal>,
    pub trigger_ns: Option<UnixNanos>,
    pub unpriced: Vec<InstrumentId>,
    pub open_positions: usize,
    pub pending_orders: usize,
    pub exit_orders: Vec<ClientOrderId>,
}

impl BondSession {
    pub(super) fn check_margin(&self, max_age: u64) -> anyhow::Result<FuturesMarginCheck> {
        let now = self.clock.try_borrow()?.timestamp_ns();
        let core = self.core.try_borrow()?;
        anyhow::ensure!(
            core.session_established() && core.is_started(),
            "inactive liquidation session"
        );
        let account_id = core.account_id;
        drop(core);
        let mut inner = self.inner.try_borrow_mut()?;
        anyhow::ensure!(
            max_age > 0
                && matches!(inner.config.book_type, BookType::L1_MBP | BookType::L2_MBP)
                && inner.config.liquidity_consumption
                && inner.config.latency_model.is_none(),
            "expected L1 or L2 liquidity consumption without delayed commands"
        );
        let (mut report, quotes) = {
            let cache = self.cache.try_borrow()?;
            evaluate(&cache, account_id, &inner, now, max_age)?
        };

        if inner.liquidation.is_none()
            && report
                .equity_rub
                .zip(report.held_margin_rub)
                .is_some_and(|(equity, held)| report.open_positions != 0 && equity < held)
        {
            inner.liquidation = Some(Liquidation {
                at: now,
                attempted: BTreeMap::new(),
            });
        }

        if let Some(stop) = &inner.liquidation {
            report.trigger_ns = Some(stop.at);
            if report.pending_orders > 0 {
                for engine in inner.matching_engines.values_mut() {
                    engine.cancel_orders_for_liquidation(Some(account_id));
                }
                inner.drain_oto_commands();
                return Ok(report);
            }

            for (key, stamp) in quotes {
                if let Some(stop) = inner.liquidation.as_mut() {
                    if stop
                        .attempted
                        .get(&key)
                        .is_some_and(|prior| *prior >= stamp)
                    {
                        continue;
                    }
                    stop.attempted.insert(key, stamp);
                }
                let engine = inner
                    .matching_engines
                    .get_mut(&key)
                    .context("missing liquidation book")?;
                report
                    .exit_orders
                    .extend(engine.liquidate_account_positions(now, account_id));
            }
            inner.drain_oto_commands();
        }
        Ok(report)
    }
}

fn evaluate(
    cache: &Cache,
    account_id: AccountId,
    inner: &SandboxInner,
    now: UnixNanos,
    max_age: u64,
) -> anyhow::Result<(FuturesMarginCheck, BTreeMap<InstrumentId, UnixNanos>)> {
    let rub = Currency::RUB();
    let account = cache
        .account(&account_id)
        .context("missing virtual account")?;
    let AccountAny::Margin(margin) = account.as_ref() else {
        anyhow::bail!("expected margin account")
    };
    let mut equity = account
        .balance(Some(rub))
        .context("missing virtual balance")?
        .total;
    let mut held = Money::zero(rub);
    let mut quotes = BTreeMap::new();
    let mut unpriced = Vec::new();
    let positions = cache.positions_open_refs(None, None, None, Some(&account_id), None);
    let mut distinct = AHashSet::new();
    let mut current = true;

    for position in &positions {
        let key = position.instrument_id;
        let instrument = cache
            .instrument(&key)
            .context("missing liquidation contract")?;
        anyhow::ensure!(
            matches!(instrument, InstrumentAny::FuturesContract(_))
                && key.venue.as_str() == "MOEX"
                && key.symbol.as_str().ends_with("-SPBFUT")
                && position.settlement_currency == rub
                && position.multiplier == instrument.multiplier()
                && distinct.insert(key)
                && instrument
                    .info()
                    .is_some_and(|info| info.contains_key(FUTURES_MARGIN_PER_LOT)),
            "expected unique fixed-collateral SPBFUT positions"
        );
        current &= instrument.ts_init() <= now
            && instrument
                .info()
                .and_then(|info| info.get(FUTURES_MARGIN_VALID_THROUGH_NS))
                .and_then(serde_json::Value::as_u64)
                .is_some_and(|end| now.as_u64() <= end);
        let side = if position.is_long() {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        let required = margin.calculate_initial_margin_for_side(
            instrument,
            position.quantity,
            instrument.price_increment(),
            side,
            None,
        )?;
        held = held
            .checked_add(required)
            .context("held collateral overflow")?;
        let Some(quote) = executable_quote(cache, inner, key, now, max_age) else {
            unpriced.push(key);
            continue;
        };
        let price = if position.is_long() {
            quote.bid_price
        } else {
            quote.ask_price
        };
        let pnl = position.try_unrealized_pnl(price)?;
        equity = equity.checked_add(pnl).context("virtual equity overflow")?;
        quotes.insert(key, quote.ts_init);
    }
    let pending = cache.orders_open_count(None, None, None, Some(&account_id), None)
        + cache.orders_inflight_count(None, None, None, Some(&account_id), None);
    unpriced.sort_unstable();
    Ok((
        FuturesMarginCheck {
            equity_rub: unpriced.is_empty().then(|| equity.as_decimal()),
            held_margin_rub: current.then(|| held.as_decimal()),
            trigger_ns: None,
            open_positions: positions.len(),
            pending_orders: pending,
            unpriced,
            exit_orders: Vec::new(),
        },
        quotes,
    ))
}

fn executable_quote(
    cache: &Cache,
    inner: &SandboxInner,
    key: InstrumentId,
    now: UnixNanos,
    max_age: u64,
) -> Option<QuoteTick> {
    let quote = cache.quote(&key)?;
    let session = cache.continuous_trading_session(&key)?;
    let engine = inner.matching_engines.get(&key)?;
    let instrument = cache.instrument(&key)?;
    (session.is_open
        && !cache.has_trading_status_gap(&key)
        && cache.order_entry_permissions(&key)?.market
        && instrument.contract_available_at(now)
        && instrument.meets_quote_rules(quote)
        && quote.ts_event >= session.ts_event
        && quote.ts_init >= session.ts_init
        && quote.ts_event <= quote.ts_init
        && quote.ts_init <= now
        && now.as_u64() - quote.ts_event.as_u64() <= max_age
        && engine.market_status == MarketStatus::Open
        && engine.get_book().ts_last == quote.ts_event
        && engine.best_bid_price() == Some(quote.bid_price)
        && engine.best_ask_price() == Some(quote.ask_price)
        && (inner.config.book_type != BookType::L2_MBP
            || (engine.get_book().min_event_time() == quote.ts_event
                && engine.get_book().best_bid_size() == Some(quote.bid_size)
                && engine.get_book().best_ask_size() == Some(quote.ask_size)))
        && quote.bid_price < quote.ask_price
        && quote.bid_price.is_positive()
        && quote.bid_size.non_zero()
        && quote.ask_size.non_zero())
    .then_some(*quote)
}

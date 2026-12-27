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

//! Validate bond market observations before delivery to simulation modules and strategies.

use nautilus_model::{
    data::{BookOrder, Data, HasTsInit, OrderBookDeltas},
    enums::{BookAction, OrderSide, RecordFlag},
    instruments::{Bond, InstrumentAny},
    types::{Price, Quantity},
};

use super::SimulatedExchange;

impl SimulatedExchange {
    // A dedicated settlement route owns its L3 input. Other registered bonds
    // can publish observations without creating a generic matching engine.
    pub(super) fn prepare_market_observation(&mut self, data: &Data) -> anyhow::Result<bool> {
        let id = data.instrument_id();
        let passive = if let Some(InstrumentAny::Bond(bond)) = self.instruments.get(&id)
            && !self.bond_replay_routes.contains_key(&id)
        {
            validate(bond, data)?;
            true
        } else {
            false
        };
        self.pre_process_modules(data)?;
        Ok(passive)
    }
}

fn price(bond: &Bond, value: Price) -> anyhow::Result<()> {
    let tick = bond.price_increment();
    anyhow::ensure!(
        value.is_positive()
            && !value.is_error()
            && value.precision == tick.precision
            && tick.is_positive()
            && value.raw() % tick.raw() == 0,
        "bond observation price is invalid or off tick"
    );
    Ok(())
}

fn size(lot: Quantity, value: Quantity) -> anyhow::Result<()> {
    anyhow::ensure!(
        value.precision == lot.precision
            && value.is_positive()
            && value.raw().is_multiple_of(lot.raw()),
        "bond observation requires positive whole lots"
    );
    Ok(())
}

#[derive(Default)]
struct Levels {
    best_bid: Option<Price>,
    best_ask: Option<Price>,
    last_bid: Option<Price>,
    last_ask: Option<Price>,
}

impl Levels {
    fn push(&mut self, bond: &Bond, lot: Quantity, order: &BookOrder) -> anyhow::Result<()> {
        price(bond, order.price)?;
        size(lot, order.size)?;
        match order.side {
            Some(OrderSide::Buy) => {
                anyhow::ensure!(
                    self.last_bid.is_none_or(|p| p > order.price),
                    "unordered bond bids"
                );
                self.best_bid.get_or_insert(order.price);
                self.last_bid = Some(order.price);
            }
            Some(OrderSide::Sell) => {
                anyhow::ensure!(
                    self.last_ask.is_none_or(|p| p < order.price),
                    "unordered bond asks"
                );
                self.best_ask.get_or_insert(order.price);
                self.last_ask = Some(order.price);
            }
            None => anyhow::bail!("missing bond level side"),
        }

        if let (Some(bid), Some(ask)) = (self.best_bid, self.best_ask) {
            anyhow::ensure!(bid < ask, "crossed bond snapshot");
        }
        Ok(())
    }
}

fn snapshot(bond: &Bond, lot: Quantity, batch: &OrderBookDeltas) -> anyhow::Result<()> {
    let mut levels = Levels::default();
    anyhow::ensure!(!batch.deltas.is_empty(), "empty bond delta batch");
    for (index, delta) in batch.deltas.iter().enumerate() {
        let last = index + 1 == batch.deltas.len();
        anyhow::ensure!(
            delta.instrument_id == batch.instrument_id
                && delta.ts_event == batch.ts_event
                && delta.ts_init == batch.ts_init
                && RecordFlag::F_SNAPSHOT.matches(delta.flags)
                && RecordFlag::F_LAST.matches(delta.flags) == last
                && (!last || (delta.flags == batch.flags && delta.sequence == batch.sequence)),
            "incomplete or inconsistent bond snapshot"
        );

        if index == 0 {
            anyhow::ensure!(
                delta.action == BookAction::Clear,
                "bond snapshot requires an initial clear"
            );
        } else {
            anyhow::ensure!(
                delta.action == BookAction::Add,
                "unexpected bond snapshot action"
            );
            levels.push(bond, lot, &delta.order)?;
        }
    }
    Ok(())
}

fn validate(bond: &Bond, data: &Data) -> anyhow::Result<()> {
    let lot = Quantity::from_decimal_dp(bond.lot_size(), 0)?;
    anyhow::ensure!(lot.is_positive(), "invalid bond lot");
    let event = match data {
        Data::Quote(q) => {
            price(bond, q.bid_price)?;
            price(bond, q.ask_price)?;
            size(lot, q.bid_size)?;
            size(lot, q.ask_size)?;
            anyhow::ensure!(q.bid_price < q.ask_price, "crossed bond quote");
            q.ts_event
        }
        Data::Trade(t) => {
            price(bond, t.price)?;
            size(lot, t.size)?;
            t.ts_event
        }
        Data::Bar(bar) => {
            anyhow::ensure!(
                bar.bar_type.is_externally_aggregated(),
                "bond replay requires external bars"
            );

            for p in [bar.open, bar.high, bar.low, bar.close] {
                price(bond, p)?;
                anyhow::ensure!(bar.low <= p && p <= bar.high, "invalid bond bar range");
            }

            if !bar.volume.is_zero() {
                size(lot, bar.volume)?;
            }
            bar.ts_event
        }
        Data::BookDepth(depth) => {
            let mut levels = Levels::default();

            for (orders, side) in [
                (&depth.bids, OrderSide::Buy),
                (&depth.asks, OrderSide::Sell),
            ] {
                for order in orders {
                    anyhow::ensure!(order.side == Some(side), "invalid bond depth side");
                    levels.push(bond, lot, order)?;
                }
            }
            depth.ts_event
        }
        Data::BookDeltas(batch) => {
            snapshot(bond, lot, batch)?;
            batch.ts_event
        }
        _ => anyhow::bail!("unsupported bond observation"),
    };
    anyhow::ensure!(
        !event.is_zero() && event <= data.ts_init(),
        "invalid bond observation time"
    );
    Ok(())
}

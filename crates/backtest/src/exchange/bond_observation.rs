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
    identifiers::InstrumentId,
    instruments::{Bond, InstrumentAny},
    types::Price,
};

use super::SimulatedExchange;

impl SimulatedExchange {
    // A dedicated settlement route owns its L1 or L3 input. Other registered bonds
    // can publish observations without creating a generic matching engine.
    pub(super) fn prepare_market_observation(
        &mut self,
        id: InstrumentId,
        make_data: impl FnOnce() -> Data,
    ) -> anyhow::Result<bool> {
        if let Some(InstrumentAny::Bond(bond)) = self.instruments.get(&id)
            && !self.bond_replay_routes.contains_key(&id)
        {
            let data = make_data();
            validate(bond, &data)?;
            self.pre_process_modules(|| data)?;
            return Ok(true);
        }

        self.pre_process_modules(make_data)?;
        Ok(false)
    }
}

#[derive(Default)]
struct Levels {
    best_bid: Option<Price>,
    best_ask: Option<Price>,
    last_bid: Option<Price>,
    last_ask: Option<Price>,
}

impl Levels {
    fn push(&mut self, bond: &Bond, order: &BookOrder) -> anyhow::Result<()> {
        bond.validate_observation_price(order.price)?;
        bond.validate_observation_size(order.size)?;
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

fn snapshot(bond: &Bond, batch: &OrderBookDeltas) -> anyhow::Result<()> {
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
            levels.push(bond, &delta.order)?;
        }
    }
    Ok(())
}

fn validate(bond: &Bond, data: &Data) -> anyhow::Result<()> {
    let event = match data {
        Data::Quote(q) => return bond.validate_quote(q),
        Data::Trade(t) => return bond.validate_trade(t),
        Data::Bar(bar) => {
            anyhow::ensure!(
                bar.bar_type.is_externally_aggregated(),
                "bond replay requires external bars"
            );

            for p in [bar.open, bar.high, bar.low, bar.close] {
                bond.validate_observation_price(p)?;
                anyhow::ensure!(bar.low <= p && p <= bar.high, "invalid bond bar range");
            }

            if !bar.volume.is_zero() {
                bond.validate_observation_size(bar.volume)?;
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
                    levels.push(bond, order)?;
                }
            }
            depth.ts_event
        }
        Data::BookDeltas(batch) => {
            snapshot(bond, batch)?;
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

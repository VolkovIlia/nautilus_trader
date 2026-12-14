// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Run or recover one explicitly configured production spot order through `LiveNode`.

use std::{env, fs, path::PathBuf};

use anyhow::Context;
use nautilus_common::{actor::DataActor, enums::Environment, timer::TimeEvent};
use nautilus_core::UnixNanos;
use nautilus_infrastructure::sql::cache::PostgresCacheConfig;
use nautilus_live::{
    config::LiveExecutionEngineConfig,
    node::{LiveNode, LiveNodeHandle},
};
use nautilus_model::{
    data::QuoteTick,
    enums::{OrderSide, OrderStatus, TimeInForce},
    events::{
        AccountState, OrderAccepted, OrderCanceled, OrderEventAny, OrderFilled, OrderUpdated,
    },
    financial::{DatedTerms, TermsBook},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, TraderId,
        VenueOrderId,
    },
    orderbook::OrderBook,
    orders::Order,
    types::{Currency, Price, Quantity},
};
use nautilus_russian::{
    BarMapping,
    data::{TBankDataClientFactory, TBankDataConfig},
    execution_client::{
        TBankProductionExecutionConfig, TBankProductionExecutionFactory, TBankReconciliationConfig,
    },
    production_risk::{CashExposureLimits, ProductionCashRisk},
    provider::{InstrumentFamily, InstrumentManifest},
    tbank::{Environment::Production, TBankClient},
};
use nautilus_trading::{
    nautilus_strategy,
    strategy::{Strategy, StrategyConfig, StrategyCore},
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

const DATA_CLIENT: &str = "TBANK-PRODUCTION-DATA";
const EXEC_CLIENT: &str = "TBANK-PRODUCTION";
const WATCHDOG: &str = "production-cycle-watchdog";
const CANCEL_DEADLINE: &str = "production-cycle-cancel-deadline";
const WALLET: &str = "production-cycle-wallet";
const STOP: &str = "production-cycle-stop";
const BOND_CASH_DEADLINE_SECS: u64 = 120;

fn confirms_bond_cash(state: &AccountState, filled_at: UnixNanos) -> bool {
    state.is_reported
        && state.ts_event > filled_at
        && state
            .info
            .as_ref()
            .and_then(|info| info.get_bool("tbank_cash_history_verified"))
            == Some(true)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Mode {
    Verify,
    Submit,
    Sell,
    Park,
    Hold,
    Replace,
    Cancel,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    account: String,
    trader: TraderId,
    instrument: InstrumentId,
    journal_instrument: Option<InstrumentId>,
    #[serde(default)]
    additional_order_instruments: Vec<InstrumentId>,
    client_order_id: ClientOrderId,
    max_price: Decimal,
    risk: Option<ProductionCashRisk>,
    exposure_limits: Option<CashExposureLimits>,
    max_working_orders: Option<usize>,
    passive_price: Option<Decimal>,
    replacement_price: Option<Decimal>,
    min_sell_price: Option<Decimal>,
    opening_order_id: Option<ClientOrderId>,
    manifests: Vec<InstrumentManifest>,
    terms: Vec<DatedTerms>,
    journal_path: PathBuf,
    postgres: PostgresCacheConfig,
    report_path: PathBuf,
}

#[derive(Debug)]
struct Cycle {
    core: StrategyCore,
    handle: LiveNodeHandle,
    account: AccountId,
    instrument: InstrumentId,
    bond: bool,
    order_id: ClientOrderId,
    max_price: Price,
    passive_price: Option<Price>,
    replacement_price: Option<Price>,
    original_reservation: Option<(VenueOrderId, Decimal)>,
    close: Option<(ClientOrderId, Price)>,
    position_id: Option<PositionId>,
    quantity: Quantity,
    mode: Mode,
    attempted: bool,
    bond_filled_at: Option<UnixNanos>,
    report_path: PathBuf,
}

impl Cycle {
    fn submit_from_book(
        &mut self,
        instrument: InstrumentId,
        bid: (Price, Quantity),
        ask: (Price, Quantity),
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let age = self
            .clock()
            .timestamp_ns()
            .as_u64()
            .saturating_sub(at.as_u64());

        if self.attempted || instrument != self.instrument || age > 30_000_000_000 {
            return Ok(());
        }
        let (side, price) = match self.mode {
            Mode::Submit if ask.0 <= self.max_price && ask.1 >= self.quantity => {
                (OrderSide::Buy, ask.0)
            }
            Mode::Sell if self.position_id.is_some() && bid.1 >= self.quantity => {
                let (_, min_price) = self
                    .close
                    .context("sale has no opening order or price floor")?;

                if bid.0 < min_price {
                    return Ok(());
                }
                (OrderSide::Sell, bid.0)
            }
            Mode::Park | Mode::Hold => {
                let price = self.passive_price.context("park requires passive_price")?;
                if price >= bid.0 {
                    return Ok(());
                }
                (OrderSide::Buy, price)
            }
            _ => return Ok(()),
        };
        self.attempted = true;
        let order = self.order().limit(
            self.instrument,
            side,
            self.quantity,
            price,
            Some(TimeInForce::Day),
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Some(self.order_id),
        );
        self.submit_order(
            order,
            self.position_id,
            Some(ClientId::from(EXEC_CLIENT)),
            None,
        )
    }

    fn closing_position(&self) -> anyhow::Result<PositionId> {
        let (opening_id, _) = self.close.context("sale requires the opening order ID")?;
        let cache = self.cache();
        let order = cache
            .order(&opening_id)
            .context("opening order unavailable")?;
        anyhow::ensure!(
            order.status() == OrderStatus::Filled
                && order.order_side() == OrderSide::Buy
                && order.filled_qty() == self.quantity
                && order.account_id() == Some(self.account)
                && order.instrument_id() == self.instrument,
            "opening order is outside the configured one-lot buy scope"
        );
        let positions = cache.positions_open(
            None,
            Some(&self.instrument),
            Some(&order.strategy_id()),
            Some(&self.account),
            None,
        );
        let mut positions = positions.into_iter().filter(|position| {
            position.opening_order_id == opening_id
                && position.signed_qty == self.quantity.as_decimal()
        });
        let position = positions
            .next()
            .context("opening order has no matching long position")?;
        anyhow::ensure!(
            positions.next().is_none(),
            "opening order has ambiguous native positions"
        );
        Ok(position.id)
    }

    fn snapshot(&self) -> anyhow::Result<Value> {
        let account = self
            .cache()
            .account(&self.account)
            .context("native account unavailable")?;
        let wallet = account
            .balance(Some(Currency::RUB()))
            .context("native RUB wallet unavailable")?;
        let native_orders = self
            .cache()
            .orders(None, None, None, Some(&self.account), None);
        let native_positions =
            self.cache()
                .positions_open(None, None, None, Some(&self.account), None);
        let mut quantities = std::collections::BTreeMap::<_, Decimal>::new();
        for position in native_positions {
            let total = quantities
                .entry(position.instrument_id.to_string())
                .or_default();
            *total = total
                .checked_add(position.signed_qty)
                .context("native quantity overflow")?;
        }
        let positions: std::collections::BTreeMap<_, _> = quantities
            .into_iter()
            .map(|(instrument, units)| (instrument, units.to_string()))
            .collect();
        let order = self.cache().order(&self.order_id).map(|order| {
            let fills: Vec<_> = order.events().into_iter().filter_map(|event| match event {
                OrderEventAny::Filled(fill) => {
                    let mut row = json!({
                        "id": fill.trade_id.to_string(), "units": fill.last_qty.as_decimal().to_string(),
                        "commission_rub": fill.commission.map(|value| value.as_decimal().to_string()),
                    });
                    let field = if self.bond { "clean_price_percent" } else { "price_rub" };
                    row[field] = json!(fill.last_px.as_decimal().to_string());
                    Some(row)
                }
                _ => None,
            }).collect();
            json!({
                "status": order.status().to_string(), "venue_order_id": order.venue_order_id(),
                "limit_price": order.price().map(|price| price.as_decimal().to_string()),
                "filled_units": order.filled_qty().as_decimal().to_string(),
                "fills": fills,
            })
        });
        let mut snapshot = json!({
            "total_rub": wallet.total.as_decimal().to_string(),
            "free_rub": wallet.free.as_decimal().to_string(),
            "locked_rub": wallet.locked.as_decimal().to_string(),
            "open_orders": native_orders.iter().filter(|order| order.is_open()).count(),
            "positions": positions, "cycle_order": order,
        });

        if self.bond && matches!(self.mode, Mode::Submit | Mode::Sell) {
            snapshot["cash_reconciled"] = json!(self.bond_filled_at.is_some_and(|filled_at| {
                wallet.locked.as_decimal().is_zero()
                    && account
                        .last_event()
                        .is_some_and(|state| confirms_bond_cash(&state, filled_at))
            }));
        }
        Ok(snapshot)
    }

    fn after(&self, name: &str, seconds: u64) -> anyhow::Result<()> {
        let clock = self.clock();
        let at = clock
            .timestamp_ns()
            .as_u64()
            .saturating_add(seconds * 1_000_000_000);
        clock.set_time_alert_ns(name, at.into(), None, None)
    }
}

impl DataActor for Cycle {
    fn on_start(&mut self) -> anyhow::Result<()> {
        let snapshot = self.snapshot()?;
        fs::write(&self.report_path, serde_json::to_vec_pretty(&snapshot)?)?;
        if matches!(self.mode, Mode::Cancel | Mode::Replace) {
            fs::write(
                self.report_path.with_extension("startup.json"),
                serde_json::to_vec_pretty(&snapshot)?,
            )?;
        }

        match self.mode {
            Mode::Submit | Mode::Sell | Mode::Park | Mode::Hold => {
                anyhow::ensure!(
                    snapshot["cycle_order"].is_null() && snapshot["open_orders"] == 0,
                    "the order cycle requires a fresh client ID and no open orders"
                );

                if self.mode == Mode::Sell {
                    self.position_id = Some(self.closing_position()?);
                }
                self.subscribe_quotes(self.instrument, Some(ClientId::from(DATA_CLIENT)), None);
                self.request_book_snapshot(
                    self.instrument,
                    None,
                    Some(ClientId::from(DATA_CLIENT)),
                    None,
                )?;
                self.after(WATCHDOG, 45)?;
            }
            Mode::Cancel => {
                let order = self
                    .cache()
                    .order(&self.order_id)
                    .context("cancel requires a retained order")?;
                anyhow::ensure!(
                    order.is_open()
                        && order.venue_order_id().is_some()
                        && order.instrument_id() == self.instrument
                        && order.account_id() == Some(self.account),
                    "cancel requires a recovered live order in this account and instrument"
                );
                self.cancel_order(self.order_id, Some(ClientId::from(EXEC_CLIENT)), None)?;
                self.after(CANCEL_DEADLINE, 45)?;
            }
            Mode::Replace => {
                let price = self
                    .replacement_price
                    .context("replacement price missing")?;
                let order = self
                    .cache()
                    .order(&self.order_id)
                    .context("replacement requires a retained order")?;
                let venue = order
                    .venue_order_id()
                    .context("missing original venue order ID")?;
                let locked = snapshot["locked_rub"]
                    .as_str()
                    .context("native balance missing")?
                    .parse::<Decimal>()?;
                anyhow::ensure!(
                    order.status() == OrderStatus::Accepted
                        && order.filled_qty().is_zero()
                        && order.account_id() == Some(self.account)
                        && order.instrument_id() == self.instrument
                        && order.order_side() == OrderSide::Buy
                        && order.quantity() == self.quantity
                        && order.price().is_some_and(|prior| price < prior)
                        && snapshot["open_orders"] == 1
                        && locked > Decimal::ZERO,
                    "replacement requires one scoped unfilled buy with a reserved wallet"
                );
                self.original_reservation = Some((venue, locked));
                self.after(WATCHDOG, 45)?;
                self.modify_order(
                    self.order_id,
                    None,
                    Some(price),
                    None,
                    Some(ClientId::from(EXEC_CLIENT)),
                    None,
                )?;
            }
            Mode::Verify => self.after(STOP, 1)?,
        }
        Ok(())
    }

    fn on_quote(&mut self, quote: &QuoteTick) -> anyhow::Result<()> {
        self.submit_from_book(
            quote.instrument_id,
            (quote.bid_price, quote.bid_size),
            (quote.ask_price, quote.ask_size),
            quote.ts_event,
        )
    }

    fn on_book(&mut self, book: &OrderBook) -> anyhow::Result<()> {
        if let (Some(bid), Some(bid_size), Some(ask), Some(ask_size)) = (
            book.best_bid_price(),
            book.best_bid_size(),
            book.best_ask_price(),
            book.best_ask_size(),
        ) {
            self.submit_from_book(
                book.instrument_id,
                (bid, bid_size),
                (ask, ask_size),
                book.ts_last,
            )?;
        }
        Ok(())
    }

    fn on_time_event(&mut self, event: &TimeEvent) -> anyhow::Result<()> {
        if event.name.as_str() == WATCHDOG {
            self.attempted = true;

            if self
                .cache()
                .order(&self.order_id)
                .is_some_and(|order| order.is_open() && order.venue_order_id().is_some())
            {
                self.cancel_order(self.order_id, Some(ClientId::from(EXEC_CLIENT)), None)?;
            }
            self.after(STOP, 20)?;
        } else if event.name.as_str() == WALLET {
            let snapshot = self.snapshot()?;
            let status = &snapshot["cycle_order"]["status"];
            let locked: Decimal = snapshot["locked_rub"]
                .as_str()
                .context("native balance missing")?
                .parse()?;

            match self.mode {
                Mode::Submit | Mode::Sell
                    if status == "FILLED" && snapshot["cash_reconciled"] == true =>
                {
                    self.handle.stop();
                }
                Mode::Park | Mode::Hold if status == "ACCEPTED" && locked > Decimal::ZERO => {
                    fs::write(
                        self.report_path.with_extension("open.json"),
                        serde_json::to_vec_pretty(&snapshot)?,
                    )?;

                    if self.mode == Mode::Park {
                        self.handle.stop();
                    }
                }
                Mode::Replace
                    if status == "ACCEPTED"
                        && self.original_reservation.is_some_and(|(venue, original)| {
                            snapshot["cycle_order"]["venue_order_id"].as_str()
                                != Some(venue.as_str())
                                && locked > Decimal::ZERO
                                && locked < original
                        }) =>
                {
                    fs::write(
                        self.report_path.with_extension("open.json"),
                        serde_json::to_vec_pretty(&snapshot)?,
                    )?;
                    self.handle.stop();
                }
                Mode::Cancel | Mode::Park | Mode::Hold | Mode::Replace
                    if status == "CANCELED" && locked.is_zero() =>
                {
                    self.handle.stop();
                }
                _ => self.after(WALLET, 1)?,
            }
        } else if matches!(event.name.as_str(), STOP | CANCEL_DEADLINE) {
            self.handle.stop();
        }
        Ok(())
    }

    fn on_stop(&mut self) -> anyhow::Result<()> {
        fs::write(
            &self.report_path,
            serde_json::to_vec_pretty(&self.snapshot()?)?,
        )?;
        Ok(())
    }
}

nautilus_strategy!(Cycle, {
    fn on_order_accepted(&mut self, event: OrderAccepted) {
        if matches!(self.mode, Mode::Park | Mode::Hold)
            && event.client_order_id == self.order_id
            && let Err(e) = self.after(WALLET, 1)
        {
            log::error!("schedule wallet verification after broker acceptance: {e:#}");
        }
    }

    fn on_order_updated(&mut self, event: OrderUpdated) {
        if self.mode == Mode::Replace
            && event.client_order_id == self.order_id
            && let Err(e) = self.after(WALLET, 1)
        {
            log::error!("schedule wallet verification after broker replacement: {e:#}");
        }
    }

    fn on_order_canceled(&mut self, event: &OrderCanceled) {
        if event.client_order_id == self.order_id {
            let timer = if matches!(
                self.mode,
                Mode::Cancel | Mode::Park | Mode::Hold | Mode::Replace
            ) {
                WALLET
            } else {
                STOP
            };
            if let Err(e) = self.after(timer, 1) {
                log::error!("schedule wallet verification after broker cancellation: {e:#}");
            }
        }
    }

    fn on_order_filled(&mut self, event: &OrderFilled) {
        if event.client_order_id == self.order_id
            && self
                .cache()
                .order(&self.order_id)
                .is_some_and(|order| order.is_closed())
        {
            let result = if self.bond && matches!(self.mode, Mode::Submit | Mode::Sell) {
                let filled_at = self.clock().timestamp_ns();
                self.bond_filled_at = Some(filled_at);
                self.clock().cancel_timer(WATCHDOG);
                self.clock().cancel_timer(STOP);
                self.after(STOP, BOND_CASH_DEADLINE_SECS)
                    .and_then(|()| self.after(WALLET, 1))
            } else {
                self.after(STOP, 8)
            };
            if let Err(e) = result {
                log::error!("schedule completion after full execution: {e:#}");
            }
        }
    }
});

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<PathBuf> = env::args_os().skip(1).map(PathBuf::from).collect();
    let [config, token_file, mode] = args.as_slice() else {
        anyhow::bail!(
            "usage: production_spot_cycle CONFIG_JSON TOKEN_FILE verify|submit|sell|park|hold|replace|cancel"
        );
    };
    let mode = match mode.to_str() {
        Some("verify") => Mode::Verify,
        Some("submit") => Mode::Submit,
        Some("sell") => Mode::Sell,
        Some("park") => Mode::Park,
        Some("hold") => Mode::Hold,
        Some("replace") => Mode::Replace,
        Some("cancel") => Mode::Cancel,
        _ => anyhow::bail!("expected verify, submit, sell, park, hold, replace, or cancel"),
    };
    let config: Config = serde_json::from_slice(&fs::read(config)?)?;
    let max_working_orders = config.max_working_orders.unwrap_or(1);
    nautilus_russian::production_risk::validate_working_capacity(
        max_working_orders,
        config.exposure_limits,
    )?;

    if config.exposure_limits.is_some() {
        anyhow::ensure!(
            config.risk.is_some(),
            "exposure limits require a production cash profile"
        );
    }
    let token = fs::read_to_string(token_file)?.trim().to_owned();
    let broker = TBankClient::new(Production, token.clone().into(), 15)?;
    let book = TermsBook::new(config.terms.clone())?;
    let mut instruments = Vec::new();
    for manifest in &config.manifests {
        instruments.push(broker.verify_instrument(manifest, &book).await?);
    }
    let cycle_instrument = instruments
        .iter()
        .find(|row| row.manifest.mapping.instrument == config.instrument)
        .context("configured order instrument is missing")?;
    let bond = cycle_instrument.manifest.family == InstrumentFamily::Bond;
    let mapping = cycle_instrument.manifest.mapping.clone();
    let bar_mapping = BarMapping {
        bar_type: format!("{}-1-MINUTE-LAST-EXTERNAL", mapping.instrument).parse()?,
        price_precision: mapping.price_precision,
        size_precision: mapping.size_precision,
        volume_multiplier: Decimal::from(mapping.lot_size),
    };
    let quantity = Quantity::from(u64::from(mapping.lot_size));
    let max_price = Price::from_decimal_dp(config.max_price, mapping.price_precision)?;
    anyhow::ensure!(
        max_price.as_decimal() == config.max_price && config.max_price > Decimal::ZERO,
        "invalid production order price cap"
    );
    let passive_price = config
        .passive_price
        .map(|amount| -> anyhow::Result<Price> {
            let price = Price::from_decimal_dp(amount, mapping.price_precision)?;
            anyhow::ensure!(
                price.as_decimal() == amount && amount > Decimal::ZERO && price <= max_price,
                "invalid passive price or price exceeds configured maximum"
            );
            Ok(price)
        })
        .transpose()?;
    anyhow::ensure!(
        !matches!(mode, Mode::Park | Mode::Hold) || passive_price.is_some(),
        "passive execution requires passive_price"
    );
    let close = if mode == Mode::Sell {
        let opening = config
            .opening_order_id
            .context("sale requires opening_order_id")?;
        let amount = config
            .min_sell_price
            .context("sale requires min_sell_price")?;
        let price = Price::from_decimal_dp(amount, mapping.price_precision)?;
        anyhow::ensure!(
            price.as_decimal() == amount
                && amount > Decimal::ZERO
                && opening != config.client_order_id,
            "invalid sale price floor or reused opening order ID"
        );
        Some((opening, price))
    } else {
        None
    };
    let replacement_price = if mode == Mode::Replace {
        let amount = config
            .replacement_price
            .context("replacement requires replacement_price")?;
        let price = Price::from_decimal_dp(amount, mapping.price_precision)?;
        anyhow::ensure!(
            price.as_decimal() == amount && amount > Decimal::ZERO && price <= max_price,
            "invalid replacement price"
        );
        Some(price)
    } else {
        None
    };
    let account = AccountId::new_checked(format!("TBANK_PRODUCTION-{}", config.account))?;
    let journal_instrument = config.journal_instrument.unwrap_or(config.instrument);
    anyhow::ensure!(
        journal_instrument == config.instrument
            || config
                .additional_order_instruments
                .contains(&config.instrument),
        "cycle instrument is outside the configured journal order scope"
    );
    let execution = TBankProductionExecutionConfig {
        reconciliation: TBankReconciliationConfig {
            broker_account: config.account,
            token: token.clone().into(),
            journal_path: config.journal_path,
            timeout_secs: 15,
            max_operation_pages: 30,
            instruments,
        },
        terms: config.terms,
        instrument: journal_instrument,
        additional_instruments: config.additional_order_instruments,
        max_age_ns: 90_000_000_000,
    };

    if !execution.reconciliation.journal_path.try_exists()? {
        anyhow::ensure!(
            mode == Mode::Verify,
            "verify startup before operating on an order"
        );
        execution.create_journal()?;
    }
    let data = TBankDataConfig {
        instruments: vec![(bar_mapping, mapping.uid.clone())],
        environment: Production,
        token: token.into(),
        timeout_secs: 15,
    };
    let mut node = LiveNode::builder(config.trader, Environment::Live)?
        .with_load_state(true)
        .with_save_state(true)
        .with_timeout_connection_secs(90)
        .with_timeout_reconciliation_secs(120)
        .with_delay_post_stop_secs(5)
        .with_reconciliation(true)
        .with_exec_engine_config(LiveExecutionEngineConfig {
            generate_missing_orders: false,
            ..Default::default()
        })
        .with_cache_database_factory(Box::new(config.postgres))
        .add_data_client(
            Some(DATA_CLIENT.to_owned()),
            Box::new(TBankDataClientFactory),
            Box::new(data),
        )?
        .add_exec_client(
            Some(EXEC_CLIENT.to_owned()),
            Box::new(TBankProductionExecutionFactory),
            match config.risk {
                Some(risk) => {
                    execution.with_order_limits(risk, config.exposure_limits, max_working_orders)
                }
                None => Box::new(execution),
            },
        )?
        .build()?;
    let strategy = Cycle {
        core: StrategyCore::new(StrategyConfig {
            strategy_id: Some(StrategyId::from("TBANK-CYCLE")),
            ..Default::default()
        }),
        handle: node.handle(),
        account,
        instrument: config.instrument,
        bond,
        order_id: config.client_order_id,
        max_price,
        passive_price,
        replacement_price,
        original_reservation: None,
        close,
        position_id: None,
        quantity,
        mode,
        attempted: false,
        bond_filled_at: None,
        report_path: config.report_path.clone(),
    };
    node.add_strategy(strategy)?;
    node.run().await?;
    let report: Value = serde_json::from_slice(&fs::read(config.report_path)?)?;
    let expected = match mode {
        Mode::Submit | Mode::Sell => Some("FILLED"),
        Mode::Park | Mode::Replace => Some("ACCEPTED"),
        Mode::Cancel | Mode::Hold => Some("CANCELED"),
        Mode::Verify => None,
    };

    if let Some(expected) = expected {
        anyhow::ensure!(
            report["cycle_order"]["status"] == expected,
            "production cycle expected {expected}, observed {}",
            report["cycle_order"]["status"]
        );
    }

    if bond && matches!(mode, Mode::Submit | Mode::Sell) {
        anyhow::ensure!(
            report["cash_reconciled"] == true,
            "bond filled but broker cash was not reconciled before the timeout; run verify with the same client order ID"
        );
    }

    if let Some(price) = replacement_price {
        let limit: Decimal = report["cycle_order"]["limit_price"]
            .as_str()
            .context("replaced limit missing")?
            .parse()?;
        anyhow::ensure!(
            limit == price.as_decimal(),
            "replacement did not reach the requested price"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_core::{Params, UUID4};
    use nautilus_model::enums::AccountType;
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case(12, true, true, true)]
    #[case(10, true, true, false)]
    #[case(11, true, true, false)]
    #[case(12, true, false, false)]
    #[case(12, false, true, false)]
    fn bond_cycle_requires_a_new_report_backed_by_history(
        #[case] at: u64,
        #[case] is_reported: bool,
        #[case] history_verified: bool,
        #[case] expected: bool,
    ) {
        let state = AccountState::new(
            AccountId::from("TBANK_PRODUCTION-test"),
            AccountType::Cash,
            vec![],
            vec![],
            is_reported,
            UUID4::new(),
            at.into(),
            at.into(),
            Some(Currency::RUB()),
        )
        .with_info(history_verified.then(|| {
            Params::new(
                [("tbank_cash_history_verified".to_owned(), json!(true))]
                    .into_iter()
                    .collect(),
            )
        }));
        assert_eq!(confirms_bond_cash(&state, 11_u64.into()), expected);
    }
}

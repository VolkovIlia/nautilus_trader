//! Read-only estimates sharing one observed derivative wallet.

use std::{
    borrow::Cow,
    collections::{HashMap, HashSet},
    time::Duration,
};

use anyhow::Context;
use nautilus_common::messages::execution::SubmitOrder;
use nautilus_core::{UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::OrderSide,
    events::OrderInitialized,
    financial::{DatedTerms, TermsBook},
    identifiers::{AccountId, ClientOrderId, InstrumentId, OrderListId, StrategyId},
    types::{Currency, Money},
};
use rust_decimal::Decimal;

use super::{
    InstrumentFamily, TBankInstrumentUniverse, VerifiedInstrument, futures::checked_amounts,
};
use crate::{
    live_instruments::futures_margin,
    market::{MarketMapping, TradingStatus},
    orders::{OrderInstruction, PreparedOrder},
    production_cash::{OrderFunding, ProductionOrderPreviewRequest},
    risk::priced_capacity,
    tbank::TBankClient,
};

/// One limit order in a sequential estimate. Positions are signed native units.
/// Broker lot limits apply to this listing independently of the batch.
#[derive(Clone, Copy, Debug)]
pub struct DerivativeOrderPreview {
    pub account_id: AccountId,
    pub instrument_id: InstrumentId,
    pub side: OrderSide,
    pub lots: i64,
    pub max_lots: i64,
    pub position_units: i64,
    pub projected_units: i64,
    /// Additional cash including the quoted commission.
    pub required_cash: Money,
    /// Free RUB after this and all preceding estimates.
    pub remaining_cash: Money,
    pub commission: Money,
    pub exchange_limit_orders: bool,
    pub observed_at: UnixNanos,
}

// A quote is computed against the observed wallet. For repeated DAY buys,
// carry earlier lots forward without inventing fills in that observation.
struct PreviewPosition {
    held: i64,
    projected: i64,
    lots: i64,
    capacity: i64,
}

impl PreviewPosition {
    fn new(held: i64) -> Self {
        Self {
            held,
            projected: held,
            lots: 0,
            capacity: i64::MAX,
        }
    }

    // A repeated contract can only represent successive purchases. Check
    // the entire change against one refreshed listing, including short sales.
    fn verify_permissions(&self, item: &VerifiedInstrument) -> anyhow::Result<()> {
        let side = if self.projected > self.held {
            OrderSide::Buy
        } else {
            OrderSide::Sell
        };
        item.require_order_side(side)?;
        let lot = item.manifest.mapping.lot_size;
        let units = self
            .lots
            .checked_mul(i64::from(lot))
            .context("derivative position overflow")?;
        anyhow::ensure!(
            matches!(
                item.manifest.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            ) && project(
                self.held,
                side,
                units,
                lot,
                item.manifest.family == InstrumentFamily::Future,
                item.source["instrument"]["shortEnabledFlag"].as_bool() == Some(true),
            )? == self.projected,
            "derivative preview no longer matches position"
        );
        Ok(())
    }

    // A lower capacity at any one price must still cover every purchase
    // of this contract. Never credit an increase during reconciliation.
    fn confirm_quote(
        &self,
        preview: &mut DerivativeOrderPreview,
        capacity: i64,
        required: Money,
        fee: Money,
    ) -> anyhow::Result<()> {
        let limit = preview.max_lots.min(capacity);
        anyhow::ensure!(
            self.lots > 0
                && self.lots <= limit
                && preview.required_cash == required
                && preview.commission == fee,
            "derivative capacity, debit or commission changed during reconciliation"
        );
        preview.max_lots = limit;
        Ok(())
    }

    fn extend(
        &mut self,
        held: i64,
        projected: i64,
        lots: i64,
        max_lots: i64,
    ) -> anyhow::Result<(i64, i64)> {
        anyhow::ensure!(
            held == self.held
                && lots > 0
                && (self.lots == 0 || held >= 0 && self.projected > held && projected > held),
            "repeated derivative DAY estimates require long or flat purchases"
        );
        let total = self
            .lots
            .checked_add(lots)
            .context("derivative preview lot overflow")?;
        let capacity = self.capacity.min(max_lots);
        anyhow::ensure!(
            total <= capacity,
            "aggregate derivative lots exceed broker capacity"
        );
        let prior = self.projected;
        self.projected = projected
            .checked_sub(held)
            .and_then(|delta| prior.checked_add(delta))
            .context("derivative preview position overflow")?;
        self.lots = total;
        self.capacity = capacity;
        Ok((prior, self.projected))
    }
}

// Pricing and fees are per order. Status and portfolio reconciliation
// require one identity per contract, even for interleaved purchases.
pub(crate) struct PreviewPlan {
    mappings: Vec<MarketMapping>,
    positions: HashMap<InstrumentId, PreviewPosition>,
}

impl PreviewPlan {
    pub(crate) fn project(
        &mut self,
        request: &ProductionOrderPreviewRequest,
        held: i64,
        projected: i64,
        max_lots: i64,
    ) -> anyhow::Result<(i64, i64)> {
        self.positions
            .entry(request.instrument_id)
            .or_insert_with(|| PreviewPosition::new(held))
            .extend(held, projected, request.lots, max_lots)
    }

    pub(crate) fn projections(&self) -> impl Iterator<Item = (InstrumentId, i64, i64)> + '_ {
        self.positions
            .iter()
            .map(|(&id, row)| (id, row.held, row.projected))
    }

    // Existing DAY orders already consume broker capacity. Price just
    // the additional lots, carrying local exposure separately from fills.
    pub(crate) async fn working_purchase(
        &mut self,
        client: &TBankClient,
        batch: &DerivativeBatch<'_>,
        item: &VerifiedInstrument,
        book: &TermsBook,
        (account, age): (&str, u64),
        (prior, free): (i64, Money),
    ) -> anyhow::Result<DerivativeOrderPreview> {
        let [request] = batch.requests.as_ref() else {
            anyhow::bail!("expected one additional DAY purchase");
        };
        let id = request.instrument_id;
        let at = get_atomic_clock_realtime().get_time_ns();
        item.require_derivative_window(at)?;
        item.require_order_side(OrderSide::Buy)?;
        let terms = book.resolve(id, at, at)?;
        let order = batch.prepare(0, account, item, terms, 0, (at, age))?;
        let units = item.manifest.derivative_request_units(request)?;
        let max_lots = priced_capacity(client, &order, terms).await?;
        self.project(request, 0, units, max_lots)?;
        let (required_cash, commission) = client.derivative_cost(item, terms, &order, true).await?;
        let status = client.trading_status(&item.manifest.mapping).await?;
        anyhow::ensure!(
            order.side() == OrderSide::Buy
                && batch.instruction() == OrderInstruction::LimitDay
                && status.instrument == id
                && status.observed_at >= at,
            "invalid additional DAY purchase or trading status"
        );
        Ok(DerivativeOrderPreview {
            account_id: client.scoped_account(account)?,
            instrument_id: id,
            side: order.side(),
            lots: order.lots(),
            max_lots,
            position_units: prior,
            projected_units: prior
                .checked_add(units)
                .context("working DAY exposure overflow")?,
            required_cash,
            commission,
            remaining_cash: debit(free, required_cash)?,
            exchange_limit_orders: status.require_exchange_order(batch.instruction()).is_ok(),
            observed_at: status.observed_at,
        })
    }

    // The operation history can take longer to read than the original
    // quotes. Rebuild every limit with the refreshed contract and the
    // actual holding, never the projected result of a previous leg.
    pub(crate) async fn confirm_prices(
        &self,
        client: &TBankClient,
        batch: &DerivativeBatch<'_>,
        listings: &[VerifiedInstrument],
        book: &TermsBook,
        previews: &mut [DerivativeOrderPreview],
        (account, max_age_ns): (&str, u64),
    ) -> anyhow::Result<Vec<PreparedOrder>> {
        let account_id = client.scoped_account(account)?;
        anyhow::ensure!(
            previews.len() == batch.requests.len(),
            "incomplete derivative estimates"
        );

        let mut orders = Vec::with_capacity(previews.len());
        for (index, preview) in previews.iter_mut().enumerate() {
            let id = preview.instrument_id;
            let position = self
                .positions
                .get(&id)
                .context("missing derivative projection")?;
            let item = listings
                .iter()
                .find(|row| row.manifest.mapping.instrument == id)
                .context("missing derivative preview listing")?;
            let at = get_atomic_clock_realtime().get_time_ns();
            item.require_derivative_window(at)?;
            position.verify_permissions(item)?;
            let terms = book.resolve(id, at, at)?;
            let order =
                batch.prepare(index, account, item, terms, position.held, (at, max_age_ns))?;
            anyhow::ensure!(
                preview.account_id == account_id
                    && order.side() == preview.side
                    && order.lots() == preview.lots,
                "derivative preview order changed"
            );
            let capacity = priced_capacity(client, &order, terms).await?;
            let increasing = position.projected.unsigned_abs() > position.held.unsigned_abs();
            let (required, fee) = client
                .derivative_cost(item, terms, &order, increasing)
                .await?;
            position.confirm_quote(preview, capacity, required, fee)?;
            orders.push(order);
        }
        Ok(orders)
    }

    // Exchange status does not carry the directional permissions from
    // InstrumentsService. Recheck each contract once after the account read.
    pub(crate) async fn confirm_statuses(
        &self,
        client: &TBankClient,
        listings: &[VerifiedInstrument],
        book: &TermsBook,
        mut since: UnixNanos,
    ) -> anyhow::Result<HashMap<InstrumentId, TradingStatus>> {
        for mapping in &self.mappings {
            let item = listings
                .iter()
                .find(|item| item.manifest.mapping == *mapping)
                .context("missing derivative preview listing")?;
            let position = self
                .positions
                .get(&mapping.instrument)
                .context("missing derivative projection")?;
            position.verify_permissions(item)?;
            let current = item.refreshed(client, book).await?;
            anyhow::ensure!(
                current.observed_at >= since
                    && current.terms_id == item.terms_id
                    && current.min_price_increment == item.min_price_increment,
                "derivative preview reference changed or predates reconciliation"
            );
            position.verify_permissions(&current)?;
            since = current.observed_at;
        }
        let statuses = if let [mapping] = self.mappings.as_slice() {
            vec![client.trading_status(mapping).await?]
        } else {
            client.trading_statuses(&self.mappings).await?
        };
        anyhow::ensure!(
            statuses.iter().all(|status| status.observed_at >= since),
            "derivative status predates permission check"
        );
        self.index_statuses(statuses)
    }

    fn index_statuses(
        &self,
        statuses: Vec<TradingStatus>,
    ) -> anyhow::Result<HashMap<InstrumentId, TradingStatus>> {
        anyhow::ensure!(
            statuses.len() == self.mappings.len()
                && statuses
                    .iter()
                    .zip(&self.mappings)
                    .all(|(status, mapping)| status.instrument == mapping.instrument),
            "incomplete or misrouted derivative statuses"
        );
        Ok(statuses
            .into_iter()
            .map(|row| (row.instrument, row))
            .collect())
    }

    pub(crate) fn verify_mappings<'a>(
        &self,
        mut resolve: impl FnMut(InstrumentId) -> anyhow::Result<&'a MarketMapping>,
    ) -> anyhow::Result<()> {
        for mapping in &self.mappings {
            anyhow::ensure!(
                resolve(mapping.instrument)? == mapping,
                "derivative preview listing changed"
            );
        }
        Ok(())
    }
}

struct Estimate {
    position_units: i64,
    projected_units: i64,
    max_lots: i64,
    required_cash: Money,
    remaining_cash: Money,
    commission: Money,
}

// Keep the native command through the broker metadata refresh. Broker lots
// alone cannot represent native flags, client identity or time in force.
pub(crate) struct DerivativeBatch<'a> {
    pub(crate) requests: Cow<'a, [ProductionOrderPreviewRequest]>,
    commands: Vec<SubmitOrder>,
    list_id: Option<OrderListId>,
    instruction: OrderInstruction,
}

// Decimal conversion alone would accept surplus trailing zeroes that
// the native RiskEngine rejects on the same OrderInitialized event.
fn check_native_precision(init: &OrderInitialized, mapping: &MarketMapping) -> anyhow::Result<()> {
    anyhow::ensure!(
        init.quantity.precision <= mapping.size_precision,
        "derivative quantity precision exceeds instrument precision"
    );
    anyhow::ensure!(
        init.price
            .is_some_and(|price| price.precision <= mapping.price_precision),
        "derivative limit precision exceeds instrument precision"
    );
    Ok(())
}

impl<'a> DerivativeBatch<'a> {
    pub(crate) fn limits(requests: &'a [ProductionOrderPreviewRequest]) -> Self {
        Self {
            requests: Cow::Borrowed(requests),
            commands: Vec::new(),
            list_id: None,
            instruction: OrderInstruction::LimitDay,
        }
    }

    pub(crate) fn native_limits(
        instruction: OrderInstruction,
        orders: &[OrderInitialized],
        listings: &[VerifiedInstrument],
    ) -> anyhow::Result<(StrategyId, Self)> {
        Self::from_native(instruction, orders, listings, None)
    }

    fn from_native(
        instruction: OrderInstruction,
        orders: &[OrderInitialized],
        listings: &[VerifiedInstrument],
        original: Option<&SubmitOrder>,
    ) -> anyhow::Result<(StrategyId, Self)> {
        Self::from_manifests(instruction, orders, original, |id| {
            listings
                .iter()
                .find(|row| row.manifest.mapping.instrument == id)
                .map(|row| &row.manifest)
                .context("order outside derivative inventory")
        })
    }

    fn from_manifests<'b>(
        instruction: OrderInstruction,
        orders: &[OrderInitialized],
        original: Option<&SubmitOrder>,
        mut resolve: impl FnMut(InstrumentId) -> anyhow::Result<&'b super::InstrumentManifest>,
    ) -> anyhow::Result<(StrategyId, Self)> {
        let tif = match instruction {
            OrderInstruction::LimitDay => "DAY",
            OrderInstruction::LimitIoc => "IOC",
            _ => anyhow::bail!("unsupported derivative preview instruction"),
        };
        let first = orders
            .first()
            .with_context(|| format!("empty derivative {tif} batch"))?;
        let list_id = first.order_list_id;
        let mut clients = HashSet::new();
        let mut events = HashSet::new();
        let mut instruments = HashMap::new();
        let mut commands = Vec::new();
        let mut requests = Vec::new();
        let now = get_atomic_clock_realtime().get_time_ns();

        for init in orders {
            anyhow::ensure!(
                init.order_list_id == list_id
                    && (list_id.is_none()
                        || instruction == OrderInstruction::LimitDay
                            && init.instrument_id == first.instrument_id
                            && init.order_side == OrderSide::Buy),
                "expected one derivative DAY purchase list on a single contract"
            );
            let id = init.instrument_id;
            let manifest = resolve(id)?;
            anyhow::ensure!(
                init.trader_id == first.trader_id
                    && init.strategy_id == first.strategy_id
                    && init.ts_event <= now
                    && init.ts_init <= now
                    && clients.insert(crate::history_recovery::opening_request_key(
                        init.client_order_id.as_str()
                    ))
                    && events.insert(init.event_id)
                    && instruments.insert(id, init.order_side).is_none_or(|prior| {
                        instruction == OrderInstruction::LimitDay
                            && prior == OrderSide::Buy
                            && init.order_side == OrderSide::Buy
                    }),
                "duplicate, future-dated or misrouted derivative {tif}"
            );
            // The broker receives each member separately, just as in the
            // class client. Retain the list identity for journal checks.
            let mut command = original.cloned().unwrap_or_else(|| {
                SubmitOrder::new(
                    init.trader_id,
                    None,
                    init.strategy_id,
                    id,
                    init.client_order_id,
                    init.clone(),
                    None,
                    None,
                    None,
                    UUID4::new(),
                    now,
                    None,
                )
            });
            command.order_init.order_list_id = None;

            if init.reduce_only {
                anyhow::ensure!(
                    instruction == OrderInstruction::LimitIoc
                        && (init.order_side == OrderSide::Sell
                            || manifest.family == InstrumentFamily::Future),
                    "reduce-only preview requires an IOC sale or a futures cover"
                );
                // The broker prices an ordinary IOC. Keep the native intent in
                // the batch until the reconciled holding is available.
                command.order_init.reduce_only = false;
                command.position_id = None;
            }
            anyhow::ensure!(
                PreparedOrder::check_command(&command, id, now)? == instruction,
                "expected independent derivative {tif} limit"
            );
            command.order_init.reduce_only = init.reduce_only;
            command.position_id = original.and_then(|cmd| cmd.position_id);
            check_native_precision(init, &manifest.mapping)?;
            let quantity = init.quantity.as_decimal();
            let lot = Decimal::from(manifest.mapping.lot_size);
            anyhow::ensure!(
                quantity > Decimal::ZERO && quantity.checked_rem(lot) == Some(Decimal::ZERO),
                "invalid native derivative quantity"
            );
            let request = ProductionOrderPreviewRequest {
                instrument_id: id,
                side: init.order_side,
                lots: i64::try_from(
                    quantity
                        .checked_div(lot)
                        .context("invalid derivative lot size")?,
                )?,
                price: init.price.context("missing derivative limit")?.as_decimal(),
                funding: manifest.family.derivative_funding()?,
            };
            manifest.derivative_request_units(&request)?;
            requests.push(request);
            commands.push(command);
        }
        Ok((
            first.strategy_id,
            Self {
                requests: Cow::Owned(requests),
                commands,
                list_id,
                instruction,
            },
        ))
    }

    pub(crate) fn reduction(
        cmd: &SubmitOrder,
        listings: &[VerifiedInstrument],
    ) -> anyhow::Result<Self> {
        let init = &cmd.order_init;
        anyhow::ensure!(
            init.reduce_only
                && init.order_side == OrderSide::Sell
                && init.order_list_id.is_none()
                && cmd.ts_init >= init.ts_init
                && cmd.ts_init >= init.ts_event
                && cmd.position_id
                    == Some(nautilus_common::cache::netting_position_id(
                        cmd.instrument_id,
                        cmd.strategy_id,
                    )),
            "expected targeted reduce-only contract sale"
        );
        let (_, batch) = Self::from_native(
            OrderInstruction::LimitIoc,
            std::slice::from_ref(init),
            listings,
            Some(cmd),
        )?;
        Ok(batch)
    }

    pub(crate) fn purchase(
        cmd: &SubmitOrder,
        listings: &[VerifiedInstrument],
    ) -> anyhow::Result<Self> {
        let instruction = PreparedOrder::check_command(
            cmd,
            cmd.instrument_id,
            get_atomic_clock_realtime().get_time_ns(),
        )?;
        anyhow::ensure!(
            cmd.order_init.order_side == OrderSide::Buy,
            "expected contract purchase"
        );
        let (_, batch) = Self::from_native(
            instruction,
            std::slice::from_ref(&cmd.order_init),
            listings,
            Some(cmd),
        )?;
        Ok(batch)
    }

    pub(crate) fn check_journal(
        &self,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<()> {
        for command in &self.commands {
            journal.check_preview_identity(command, self.list_id)?;
        }
        Ok(())
    }

    pub(crate) fn plan<'b>(
        &self,
        mut resolve: impl FnMut(InstrumentId) -> anyhow::Result<&'b super::InstrumentManifest>,
    ) -> anyhow::Result<PreviewPlan> {
        anyhow::ensure!(
            self.commands.len() <= crate::automatic_recovery::MAX_PENDING_ORDERS,
            "derivative preview exceeds queue capacity"
        );
        let mut mappings = Vec::new();
        let mut seen = HashSet::new();

        for request in self.requests.iter() {
            let listing = resolve(request.instrument_id)?;
            listing.derivative_request_units(request)?;

            // Preserve the ordinary batch size and duplicate checks for
            // tuple estimates and IOC orders, including their error order.
            if self.commands.is_empty()
                || self.instruction != OrderInstruction::LimitDay
                || seen.insert(request.instrument_id)
            {
                mappings.push(listing.mapping.clone());
            }
        }
        crate::market::validate_snapshot_batch(&mappings)?;
        Ok(PreviewPlan {
            mappings,
            positions: HashMap::new(),
        })
    }

    // Replay the final wallet in native command order. A closing leg cannot
    // finance another leg with anticipated premium or released collateral.
    pub(crate) fn verify_ioc_wallet(
        &self,
        account: &str,
        holdings: &HashMap<InstrumentId, Decimal>,
        listings: &[VerifiedInstrument],
        orders: &[PreparedOrder],
        quotes: &[DerivativeOrderPreview],
        mut free: Money,
    ) -> anyhow::Result<()> {
        let account_id = crate::tbank::Environment::Production.account_id(account)?;
        anyhow::ensure!(
            self.instruction == OrderInstruction::LimitIoc
                && self.commands.len() == orders.len()
                && orders.len() == quotes.len()
                && !orders.is_empty()
                && free.currency == Currency::RUB(),
            "incomplete native IOC funding"
        );

        for ((cmd, order), row) in self.commands.iter().zip(orders).zip(quotes) {
            let init = &cmd.order_init;
            let id = init.instrument_id;
            let item = listings
                .iter()
                .find(|item| item.manifest.mapping.instrument == id)
                .context("missing IOC contract listing")?;
            let held = row.position_units;
            let units = order.native_units(order.lots())?;
            let next = project(
                held,
                init.order_side,
                units,
                item.manifest.mapping.lot_size,
                item.manifest.family == InstrumentFamily::Future,
                item.source["instrument"]["shortEnabledFlag"].as_bool() == Some(true),
            )?;
            let reducing = next.unsigned_abs() < held.unsigned_abs();
            anyhow::ensure!(
                order.account() == account
                    && order.is_derivative_ioc()
                    && order.matches_listing(item)
                    && order.terms_id() == item.terms_id
                    && order.request_id() == cmd.command_id
                    && order.client_order_id() == init.client_order_id
                    && order.side() == init.order_side
                    && order.native_price() == init.price.map(|price| price.as_decimal())
                    && Decimal::from(units) == init.quantity.as_decimal()
                    && (!init.reduce_only || reducing)
                    && row.account_id == account_id
                    && row.instrument_id == id
                    && row.side == order.side()
                    && row.lots == order.lots()
                    && row.lots <= row.max_lots
                    && holdings.get(&id).copied().unwrap_or_default() == Decimal::from(held)
                    && row.projected_units == next,
                "IOC quote differs from native command or reconciled holding"
            );
            anyhow::ensure!(
                row.required_cash.currency == Currency::RUB()
                    && row.commission.currency == Currency::RUB()
                    && row.remaining_cash.currency == Currency::RUB()
                    && row.commission.as_decimal() >= Decimal::ZERO
                    && row.required_cash.as_decimal() >= row.commission.as_decimal()
                    && (reducing == (row.required_cash == row.commission)),
                "invalid IOC commission or reserve"
            );

            if !reducing && item.manifest.family == InstrumentFamily::Option {
                crate::production_risk::verify_option_charge(
                    order.native_price(),
                    units,
                    item.manifest
                        .expected_underlying_units
                        .context("missing option multiplier")?,
                    row.required_cash.as_decimal(),
                    row.commission.as_decimal(),
                )?;
            }
            free = debit(free, row.required_cash)?;
            anyhow::ensure!(
                free == row.remaining_cash,
                "IOC quote differs from final free cash"
            );
        }
        Ok(())
    }

    pub(crate) fn reduction_commands(&self) -> anyhow::Result<&[SubmitOrder]> {
        anyhow::ensure!(
            self.instruction == OrderInstruction::LimitIoc
                && self.list_id.is_none()
                && !self.commands.is_empty()
                && self.commands.len() == self.requests.len()
                && self.commands.iter().all(|cmd| {
                    cmd.order_init.reduce_only && cmd.order_init.order_side == OrderSide::Sell
                }),
            "local contract holdings require native reduce-only IOC sales"
        );
        Ok(&self.commands)
    }

    pub(crate) fn independent_day_commands(&self) -> Option<&[SubmitOrder]> {
        (self.instruction == OrderInstruction::LimitDay
            && self.list_id.is_none()
            && self.commands.len() > 1
            && self.commands.len() == self.requests.len())
        .then_some(&self.commands)
    }

    pub(crate) fn standalone_command(&self) -> Option<&SubmitOrder> {
        match self.commands.as_slice() {
            [command] if self.list_id.is_none() => Some(command),
            _ => None,
        }
    }

    pub(crate) const fn instruction(&self) -> OrderInstruction {
        self.instruction
    }

    pub(crate) fn prepare(
        &self,
        index: usize,
        account: &str,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        held: i64,
        (at, age): (UnixNanos, u64),
    ) -> anyhow::Result<PreparedOrder> {
        let request = self
            .requests
            .get(index)
            .context("missing derivative request")?;
        let units = item.manifest.derivative_request_units(request)?;

        if self.commands.is_empty() {
            return PreparedOrder::prepare(
                account,
                UUID4::new(),
                ClientOrderId::from("DERIVATIVE-PREVIEW"),
                item,
                terms,
                request.side,
                self.instruction(),
                Decimal::from(units),
                Some(request.price),
                at,
                age,
            );
        }
        let command = self
            .commands
            .get(index)
            .context("missing native derivative command")?;
        check_native_precision(&command.order_init, &item.manifest.mapping)?;
        let mut wire = Cow::Borrowed(command);
        if command.order_init.reduce_only {
            let next = project(
                held,
                request.side,
                units,
                item.manifest.mapping.lot_size,
                item.manifest.family == InstrumentFamily::Future,
                false,
            )?;
            anyhow::ensure!(
                self.instruction == OrderInstruction::LimitIoc
                    && next.unsigned_abs() < held.unsigned_abs(),
                "reduce-only IOC must decrease the observed derivative position"
            );
            let wire = wire.to_mut();
            wire.order_init.reduce_only = false;
            wire.position_id = None;
        }
        let order = PreparedOrder::from_command(account, &wire, item, terms, at, age)?;
        anyhow::ensure!(
            order.instruction() == self.instruction()
                && order.lots() == request.lots
                && order.side() == request.side
                && order.native_price() == Some(request.price),
            "native derivative order changed during refresh"
        );
        Ok(order)
    }
}

impl TBankInstrumentUniverse {
    pub(crate) fn derivative_funding(&self, id: InstrumentId) -> anyhow::Result<OrderFunding> {
        self.manifest(&id)?.family.derivative_funding()
    }
}

impl super::InstrumentManifest {
    pub(crate) fn derivative_request_units(
        &self,
        request: &ProductionOrderPreviewRequest,
    ) -> anyhow::Result<i64> {
        anyhow::ensure!(
            request.instrument_id == self.mapping.instrument,
            "instrument outside derivative inventory"
        );
        anyhow::ensure!(
            request.funding == self.family.derivative_funding()?,
            "incorrect derivative funding"
        );
        anyhow::ensure!(
            self.family != InstrumentFamily::Option || request.price > Decimal::ZERO,
            "invalid option price"
        );
        request
            .lots
            .checked_mul(i64::from(self.mapping.lot_size))
            .filter(|n| *n > 0)
            .context("invalid derivative lot count")
    }
}

impl InstrumentFamily {
    pub(crate) fn derivative_funding(self) -> anyhow::Result<OrderFunding> {
        match self {
            Self::Future => Ok(OrderFunding::Margin),
            Self::Option => Ok(OrderFunding::OwnFunds),
            _ => anyhow::bail!("expected a future or option"),
        }
    }
}

fn project(
    held: i64,
    side: OrderSide,
    units: i64,
    lot: u32,
    future: bool,
    shortable: bool,
) -> anyhow::Result<i64> {
    anyhow::ensure!(
        lot > 0 && held % i64::from(lot) == 0 && units > 0 && units % i64::from(lot) == 0,
        "invalid derivative lot alignment"
    );
    let next = match side {
        OrderSide::Buy => held.checked_add(units),
        OrderSide::Sell => held.checked_sub(units),
    }
    .context("derivative position overflow")?;
    anyhow::ensure!(
        held == 0 || next == 0 || held.signum() == next.signum(),
        "derivative reversal requires separate orders"
    );
    anyhow::ensure!(
        future || (held >= 0 && next >= 0),
        "uncovered option position"
    );
    anyhow::ensure!(
        next >= 0 || next > held || shortable,
        "short futures unavailable"
    );
    Ok(next)
}

fn debit(free: Money, cost: Money) -> anyhow::Result<Money> {
    let remaining = free
        .as_decimal()
        .checked_sub(cost.as_decimal())
        .context("derivative budget overflow")?;
    anyhow::ensure!(
        cost.as_decimal() >= Decimal::ZERO && remaining >= Decimal::ZERO,
        "insufficient derivative cash or invalid debit"
    );
    Ok(Money::from_decimal_exact(remaining, Currency::RUB())?)
}

impl TBankClient {
    async fn derivative_cost(
        &self,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        order: &PreparedOrder,
        increasing: bool,
    ) -> anyhow::Result<(Money, Money)> {
        let lots = order.lots();

        if item.manifest.family == InstrumentFamily::Option {
            let quote = self
                .estimate_option_premium(order, lots, item, terms)
                .await?;
            let fee = quote.commission;
            let cost = if increasing {
                let total = quote
                    .broker_premium
                    .as_decimal()
                    .checked_add(fee.as_decimal())
                    .context("option premium overflow")?;
                Money::from_decimal_exact(total, Currency::RUB())?
            } else {
                fee
            };
            return Ok((cost, fee));
        }

        if increasing {
            let (buy, sell) = futures_margin(self, item).await?;
            let reference = if order.side() == OrderSide::Buy {
                buy
            } else {
                sell
            };
            let quote = self
                .estimate_futures_margin(order, lots, terms, reference)
                .await?;
            return Ok((quote.required_cash, quote.commission));
        }
        let response = self.derivative_order_price(order, lots).await?;
        let (_, _, commission) =
            checked_amounts(self.environment(), order, lots, terms, &response)?;
        let fee = Money::from_decimal_exact(commission, Currency::RUB())?;
        Ok((fee, fee))
    }

    /// Estimate distinct derivative limits against one quiet RUB account in request order.
    /// No sale proceeds or collateral releases are credited. Exchange availability is
    /// reported separately. This does not reserve funds or authorize execution.
    ///
    /// # Errors
    /// Returns an error if observations disagree, an order reverses a position,
    /// an option sale is uncovered, terms are invalid or limits or funds are insufficient.
    pub async fn preview_derivative_orders(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        requests: &[ProductionOrderPreviewRequest],
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<DerivativeOrderPreview>> {
        let (previews, _, _, _) = self
            .derivative_preview_cut(
                account,
                provider,
                &DerivativeBatch::limits(requests),
                max_age_ns,
            )
            .await?;
        Ok(previews)
    }

    /// Estimate native DAY or IOC limits in order against one quiet derivative account.
    /// Repeated DAY purchases share broker capacity and accumulate exposure. An IOC
    /// reduction checks the broker holding only. This read does not check the local
    /// journal or operator profile, reserve collateral or authorize execution.
    ///
    /// # Errors
    /// Returns an error if identities, instructions, positions, available funds
    /// or broker observations fail validation.
    pub async fn preview_derivative_limits(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        orders: &[OrderInitialized],
        max_age_ns: u64,
    ) -> anyhow::Result<Vec<DerivativeOrderPreview>> {
        use nautilus_model::enums::TimeInForce;

        let first = orders.first().context("empty native derivative preview")?;
        let instruction = match first.time_in_force {
            TimeInForce::Day => OrderInstruction::LimitDay,
            TimeInForce::Ioc => OrderInstruction::LimitIoc,
            _ => anyhow::bail!("expected DAY or IOC derivative limits"),
        };
        let (_, batch) = DerivativeBatch::from_manifests(instruction, orders, None, |id| {
            provider.manifest(&id)
        })?;
        let (previews, _, _, _) = self
            .derivative_preview_cut(account, provider, &batch, max_age_ns)
            .await?;
        Ok(previews)
    }

    pub(crate) async fn derivative_preview_cut(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        batch: &DerivativeBatch<'_>,
        max_age_ns: u64,
    ) -> anyhow::Result<(
        Vec<DerivativeOrderPreview>,
        crate::accounts::AccountObservation,
        crate::accounts::AccountObservation,
        PreviewPlan,
    )> {
        let requests = batch.requests.as_ref();
        let account_id = self.scoped_account(account)?;
        provider.check_position_scope()?;
        provider.check_derivative_inventory()?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid derivative preview age budget"
        );
        anyhow::ensure!(!requests.is_empty(), "empty derivative preview");
        let mut plan = batch.plan(|id| provider.manifest(&id))?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let first = self.account_access(account).await?;
            anyhow::ensure!(
                first.full_access,
                "derivative preview requires full account access"
            );
            let verified = provider.verify_all(self).await?;
            self.require_quiet_derivative_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            let now = || get_atomic_clock_realtime().get_time_ns();
            let balance = before.derivative_balance(&verified, &left, now(), max_age_ns)?;
            let mut free = balance.free;
            let mut estimates = Vec::new();

            for (index, request) in requests.iter().enumerate() {
                let instrument_id = request.instrument_id;
                let item = verified
                    .iter()
                    .find(|row| row.manifest.mapping.instrument == instrument_id)
                    .context("derivative outside verified scope")?;
                let at = now();
                anyhow::ensure!(
                    first.window.received_at <= item.observed_at
                        && item.observed_at <= before.positions_window.started_at
                        && left.window.received_at <= at,
                    "derivative observations out of order"
                );
                item.require_derivative_window(at)?;
                let terms = provider.book.resolve(instrument_id, at, at)?;
                let held = before
                    .holdings
                    .iter()
                    .find(|row| row.instrument == instrument_id)
                    .map_or(0, |row| row.quantity);
                let order = batch.prepare(index, account, item, terms, held, (at, max_age_ns))?;
                let units = item.manifest.derivative_request_units(request)?;
                let next = project(
                    held,
                    request.side,
                    units,
                    item.manifest.mapping.lot_size,
                    item.manifest.family == InstrumentFamily::Future,
                    item.source["instrument"]["shortEnabledFlag"].as_bool() == Some(true),
                )?;
                let max_lots = priced_capacity(self, &order, terms).await?;
                let (position_units, projected_units) =
                    plan.project(request, held, next, max_lots)?;
                let (required_cash, commission) = self
                    .derivative_cost(
                        item,
                        terms,
                        &order,
                        next.unsigned_abs() > held.unsigned_abs(),
                    )
                    .await?;
                free = debit(free, required_cash)?;
                estimates.push((
                    item,
                    &terms.id,
                    Estimate {
                        position_units,
                        projected_units,
                        max_lots,
                        required_cash,
                        remaining_cash: free,
                        commission,
                    },
                ));
            }
            let priced_at = now();
            let after = self.account_observation(account, &verified).await?;
            let right = self.account_withdrawal(account).await?;
            self.require_quiet_derivative_account(account).await?;
            let statuses = plan
                .confirm_statuses(self, &verified, &provider.book, right.window.received_at)
                .await?;
            let last = self.account_access(account).await?;
            let end = last.window.received_at;
            first.window.validate(end, max_age_ns, max_age_ns)?;
            last.window.validate(end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                last.full_access
                    && first.opened_at == last.opened_at
                    && left.window.received_at <= priced_at
                    && priced_at <= after.positions_window.started_at,
                "derivative account or chronology changed"
            );
            provider.check_inventory_terms(&verified, end)?;
            before.verify_convergence(&after, end, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                balance == after.derivative_balance(&verified, &right, end, max_age_ns)?,
                "derivative wallet changed"
            );
            let mut previews = Vec::new();

            for (request, (item, terms_id, estimate)) in requests.iter().zip(estimates) {
                let status = statuses
                    .get(&request.instrument_id)
                    .context("missing derivative status")?;
                item.require_derivative_window(end)?;
                anyhow::ensure!(
                    status.instrument == request.instrument_id
                        && right.window.received_at <= status.observed_at
                        && status.observed_at <= last.window.started_at
                        && &provider.book.resolve(request.instrument_id, end, end)?.id == terms_id,
                    "derivative status or terms changed"
                );
                previews.push(DerivativeOrderPreview {
                    account_id,
                    instrument_id: request.instrument_id,
                    side: request.side,
                    lots: request.lots,
                    max_lots: estimate.max_lots,
                    position_units: estimate.position_units,
                    projected_units: estimate.projected_units,
                    required_cash: estimate.required_cash,
                    remaining_cash: estimate.remaining_cash,
                    commission: estimate.commission,
                    exchange_limit_orders: status
                        .require_exchange_order(batch.instruction())
                        .is_ok(),
                    observed_at: end,
                });
            }
            Ok((previews, before, after, plan))
        })
        .await
        .context("derivative preview timed out")?
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case::purchase(0, 10, 20)]
    #[case::cover(-30, -20, -10)]
    #[case::sale(30, 20, 10)]
    fn derivative_preview_confirms_each_quote_against_aggregate_lots(
        #[case] held: i64,
        #[case] first: i64,
        #[case] next: i64,
    ) {
        let mut position = PreviewPosition::new(held);
        let lots = if held == 0 { 1 } else { 2 };
        if held == 0 {
            position.extend(held, first, 1, 4).unwrap();
        }
        let (prior, projected) = position
            .extend(held, if held == 0 { first } else { next }, lots, 4)
            .unwrap();
        assert_eq!(projected, next);
        let cost = Money::from("1.01 RUB");
        let fee = Money::from("0.01 RUB");
        let mut row = DerivativeOrderPreview {
            account_id: crate::tbank::Environment::Production
                .account_id("account")
                .unwrap(),
            instrument_id: InstrumentId::from("CONTRACT.MOEX"),
            side: if next > held {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            },
            lots,
            max_lots: 4,
            position_units: prior,
            projected_units: projected,
            required_cash: cost,
            remaining_cash: Money::from("10 RUB"),
            commission: fee,
            exchange_limit_orders: true,
            observed_at: 20.into(),
        };

        for (limit, debit, commission) in [
            (1, cost, fee),
            (2, Money::from("1.02 RUB"), fee),
            (2, cost, Money::from("0.02 RUB")),
        ] {
            assert!(
                position
                    .confirm_quote(&mut row, limit, debit, commission)
                    .is_err()
            );
            assert_eq!(row.max_lots, 4);
        }
        position.confirm_quote(&mut row, 2, cost, fee).unwrap();
        position.confirm_quote(&mut row, 5, cost, fee).unwrap();
        assert_eq!(row.max_lots, 2);
    }

    #[rstest::rstest]
    fn interleaved_day_preview_binds_status_and_position_to_each_contract() {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        let (mut first, _) = crate::orders::tests::fixture();
        first.manifest.family = InstrumentFamily::Option;
        let mut second = first.clone();
        let a = first.manifest.mapping.instrument;
        let b = InstrumentId::from("SECOND.MOEX");
        second.manifest.mapping.instrument = b;
        second.manifest.mapping.uid = "second-uid".into();
        let orders = [("one", a), ("two", b), ("three", a)].map(|(id, instrument)| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument)
                .client_order_id(ClientOrderId::from(id))
                .side(OrderSide::Buy)
                .quantity(Quantity::from(10))
                .price(Price::from("1.25"))
                .time_in_force(TimeInForce::Day)
                .build()
                .init_event()
                .clone()
        });
        let listings = [first, second];
        let (_, batch) =
            DerivativeBatch::native_limits(OrderInstruction::LimitDay, &orders, &listings).unwrap();
        assert!(batch.standalone_command().is_none());
        let resolve = |id| Ok(&listings[usize::from(id == b)].manifest);
        let mut plan = batch.plan(resolve).unwrap();
        assert_eq!(plan.mappings.len(), 2);
        assert!(
            DerivativeBatch::limits(&batch.requests)
                .plan(resolve)
                .is_err()
        );
        let status = |instrument| TradingStatus {
            instrument,
            source_status: "SECURITY_TRADING_STATUS_NORMAL_TRADING".into(),
            limit_orders: instrument == a,
            market_orders: false,
            api_trading: true,
            observed_at: 1.into(),
        };
        assert!(plan.index_statuses(vec![status(a)]).is_err());
        assert!(plan.index_statuses(vec![status(b), status(a)]).is_err());
        assert!(plan.index_statuses(vec![status(a), status(a)]).is_err());
        let statuses = plan.index_statuses(vec![status(a), status(b)]).unwrap();
        assert!(statuses[&a].limit_orders);
        assert!(!statuses[&b].limit_orders);
        let mut changed = listings[0].manifest.mapping.clone();
        changed.uid = "foreign".into();
        assert!(plan.verify_mappings(|_| Ok(&changed)).is_err());

        for (request, (held, prior, next)) in
            batch
                .requests
                .iter()
                .zip([(0, 0, 10), (30, 30, 40), (0, 10, 20)])
        {
            assert_eq!(
                plan.project(request, held, held + 10, 2).unwrap(),
                (prior, next)
            );
        }

        for item in &listings {
            let position = &plan.positions[&item.manifest.mapping.instrument];
            position.verify_permissions(item).unwrap();
            let mut denied = item.clone();
            denied.buy_available = false;
            assert!(position.verify_permissions(&denied).is_err());
        }
        let projections: HashSet<_> = plan.projections().collect();
        assert_eq!(projections, HashSet::from([(a, 0, 20), (b, 30, 40)]));
    }

    #[rstest::rstest]
    #[case::buy(0, 10, "sell", true)]
    #[case::buy_revoked(0, 10, "buy", false)]
    #[case::api_revoked(0, 10, "api", false)]
    #[case::sell_revoked(20, 10, "sell", false)]
    #[case::reduce_long(20, 10, "short", true)]
    #[case::open_short(0, -10, "none", true)]
    #[case::short_revoked(0, -10, "short", false)]
    #[case::increase_short(-10, -20, "missing", false)]
    #[case::cover_short(-20, -10, "missing", true)]
    #[case::close_short(-10, 0, "short", true)]
    #[case::cover_buy_revoked(-20, -10, "buy", false)]
    #[case::reversal(10, -10, "none", false)]
    #[case::size_changed(0, 20, "none", false)]
    #[case::uncovered_option(0, -10, "option", false)]
    fn derivative_preview_rechecks_direction_and_short_permission(
        #[case] held: i64,
        #[case] projected: i64,
        #[case] change: &str,
        #[case] accepted: bool,
    ) {
        let (mut item, _) = crate::orders::tests::fixture();
        item.manifest.family = if change == "option" {
            InstrumentFamily::Option
        } else {
            InstrumentFamily::Future
        };
        item.api_trade_available = change != "api";
        item.buy_available = change != "buy";
        item.sell_available = change != "sell";
        if change != "missing" {
            item.source["instrument"]["shortEnabledFlag"] = (change != "short").into();
        }
        let mut position = PreviewPosition::new(held);
        position.extend(held, projected, 1, 1).unwrap();
        assert_eq!(position.verify_permissions(&item).is_ok(), accepted);
    }

    #[rstest::rstest]
    fn day_preview_carries_position_and_tightest_lot_limit() {
        let mut position = PreviewPosition::new(10);
        assert_eq!(position.extend(10, 30, 2, 4).unwrap(), (10, 30));
        assert!(position.extend(10, 40, 3, 5).is_err());
        assert!(position.extend(10, 30, 2, 3).is_err());
        assert!(position.extend(20, 30, 1, 4).is_err());
        assert!(position.extend(10, 0, 1, 4).is_err());
        assert_eq!(position.extend(10, 30, 2, 4).unwrap(), (30, 50));
        assert_eq!((position.held, position.projected), (10, 50));
    }

    #[rstest::rstest]
    fn day_preview_rejects_repeated_covers_and_overflow() {
        let mut short = PreviewPosition::new(-2);
        assert_eq!(short.extend(-2, -1, 1, 2).unwrap(), (-2, -1));
        assert!(short.extend(-2, -1, 1, 2).is_err());
        let mut position = PreviewPosition::new(0);
        position.extend(0, i64::MAX, 1, 2).unwrap();
        assert!(position.extend(0, 1, 1, 2).is_err());
        let mut lots = PreviewPosition::new(0);
        lots.extend(0, i64::MAX, i64::MAX, i64::MAX).unwrap();
        assert!(lots.extend(0, 1, 1, i64::MAX).is_err());
    }

    #[rstest::rstest]
    fn native_day_purchase_list_preserves_members_and_checks_journal(
        #[values(InstrumentFamily::Future, InstrumentFamily::Option)] family: InstrumentFamily,
    ) {
        use nautilus_model::{financial::QuoteConvention, identifiers::ClientId};

        use crate::{order_journal::OrderJournal, order_list, tbank::Environment};

        let (mut item, mut terms) = crate::orders::tests::fixture();
        item.manifest.family = family;
        if family == InstrumentFamily::Future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
        }
        let client = ClientId::from("TBANK");
        let (cache, list) = order_list::tests::cash_pair(client, terms.instrument);
        let legs = order_list::list_commands(
            &cache,
            Environment::Sandbox,
            client,
            list.trader_id,
            terms.instrument,
            &list,
        )
        .unwrap();
        let build = |events: &[OrderInitialized]| {
            DerivativeBatch::native_limits(
                OrderInstruction::LimitDay,
                events,
                std::slice::from_ref(&item),
            )
        };
        let (_, batch) = build(&list.order_inits).unwrap();
        assert_eq!(batch.list_id, Some(list.order_list.id));
        let (_, single_member) = build(&list.order_inits[..1]).unwrap();
        assert!(single_member.standalone_command().is_none());
        let at = get_atomic_clock_realtime().get_time_ns();
        let mut refreshed = item.clone();
        refreshed.observed_at = at;

        for (index, init) in list.order_inits.iter().enumerate() {
            let order = batch
                .prepare(index, "account", &refreshed, &terms, 0, (at, 1))
                .unwrap();
            assert_eq!(init.order_list_id, batch.list_id);
            assert_eq!(order.client_order_id(), init.client_order_id);
            assert_eq!(order.lots(), 2);
            assert_eq!(order.native_price(), init.price.map(|p| p.as_decimal()));
            assert_eq!(order.instruction(), OrderInstruction::LimitDay);
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("list.journal");
        let journal = OrderJournal::create(&path, "account").unwrap();
        let original = std::fs::read(&path).unwrap();
        batch.check_journal(&journal).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), original);
        journal
            .retain_list_admission(&cache, client, &legs, &item)
            .unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let mut events = list.order_inits.clone();
        for (index, init) in events.iter_mut().enumerate() {
            init.event_id = UUID4::new();
            init.client_order_id = ClientOrderId::from(format!("fresh-{index}").as_str());
        }
        let (_, reused) = build(&events).unwrap();
        assert!(
            reused
                .check_journal(&journal)
                .unwrap_err()
                .to_string()
                .contains("duplicate derivative preview list")
        );
        events[1].order_list_id = None;
        assert!(build(&events).is_err());
        events[1].order_list_id = events[0].order_list_id;
        events[1].parent_order_id = Some(events[0].client_order_id);
        assert!(build(&events).is_err());
    }

    #[rstest::rstest]
    fn repeated_native_contract_requires_day_buys(
        #[values(OrderInstruction::LimitIoc, OrderInstruction::LimitDay)]
        instruction: OrderInstruction,
        #[values(OrderSide::Buy, OrderSide::Sell)] first: OrderSide,
        #[values(OrderSide::Buy, OrderSide::Sell)] second: OrderSide,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };
        let (mut item, _) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Option;
        let day = instruction == OrderInstruction::LimitDay;
        let orders = [("first", first), ("second", second)].map(|(id, side)| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(item.manifest.mapping.instrument)
                .client_order_id(ClientOrderId::from(id))
                .side(side)
                .quantity(Quantity::from(20))
                .price(Price::from("1.25"))
                .time_in_force(if day {
                    TimeInForce::Day
                } else {
                    TimeInForce::Ioc
                })
                .build()
                .init_event()
                .clone()
        });
        let result = DerivativeBatch::native_limits(instruction, &orders, &[item]);
        assert_eq!(
            result.is_ok(),
            day && first == OrderSide::Buy && second == OrderSide::Buy
        );
    }

    #[rstest::rstest]
    fn mixed_ioc_preview_never_reinvests_unsettled_sale_proceeds() {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            financial::QuoteConvention,
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        let (mut future, mut points) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        points.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::ONE,
        };
        let (mut option, mut premium) = crate::orders::tests::fixture();
        premium.instrument = InstrumentId::from("OPTION.MOEX");
        option.manifest.mapping.instrument = premium.instrument;
        option.manifest.mapping.uid = "option-uid".into();
        option.manifest.position_uid = "option-position".into();
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.expected_underlying_units = Some(Decimal::ONE);
        let mut listings = [future, option];
        let event = |instrument, side, id: &str| {
            OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(instrument)
                .client_order_id(ClientOrderId::from(id))
                .side(side)
                .quantity(Quantity::from(10))
                .price(Price::from("1.25"))
                .time_in_force(TimeInForce::Ioc)
                .reduce_only(side == OrderSide::Sell)
                .build()
                .init_event()
                .clone()
        };
        let events = [
            event(points.instrument, OrderSide::Sell, "exit"),
            event(premium.instrument, OrderSide::Buy, "enter"),
        ];
        let (_, batch) =
            DerivativeBatch::native_limits(OrderInstruction::LimitIoc, &events, &listings).unwrap();
        let at = get_atomic_clock_realtime().get_time_ns();
        for listing in &mut listings {
            listing.observed_at = at;
        }
        let orders = [
            batch
                .prepare(0, "account", &listings[0], &points, 10, (at, 1))
                .unwrap(),
            batch
                .prepare(1, "account", &listings[1], &premium, 0, (at, 1))
                .unwrap(),
        ];
        let holdings = HashMap::from([(points.instrument, Decimal::TEN)]);
        let sale = DerivativeOrderPreview {
            account_id: crate::tbank::Environment::Production
                .account_id("account")
                .unwrap(),
            instrument_id: points.instrument,
            side: OrderSide::Sell,
            lots: 1,
            max_lots: 1,
            position_units: 10,
            projected_units: 0,
            commission: Money::from("0.01 RUB"),
            required_cash: Money::from("0.01 RUB"),
            remaining_cash: Money::from("12.51 RUB"),
            exchange_limit_orders: true,
            observed_at: at,
        };
        let purchase = DerivativeOrderPreview {
            instrument_id: premium.instrument,
            side: OrderSide::Buy,
            position_units: 0,
            projected_units: 10,
            required_cash: Money::from("12.51 RUB"),
            remaining_cash: Money::from("0 RUB"),
            ..sale
        };
        let verify = |quotes: &[_], free| {
            batch.verify_ioc_wallet("account", &holdings, &listings, &orders, quotes, free)
        };
        let free = Money::from("12.52 RUB");
        verify(&[sale, purchase], free).unwrap();
        assert!(verify(&[sale], free).is_err());
        assert!(verify(&[purchase, sale], free).is_err());
        assert!(verify(&[sale, purchase], Money::from("12.51 RUB")).is_err());
        let understated = DerivativeOrderPreview {
            required_cash: Money::from("12.50 RUB"),
            remaining_cash: Money::from("0.01 RUB"),
            ..purchase
        };
        assert!(verify(&[sale, understated], free).is_err());
        let inflated = DerivativeOrderPreview {
            remaining_cash: Money::from("25.01 RUB"),
            ..sale
        };
        assert!(verify(&[inflated, purchase], free).is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, OrderSide::Sell, 1)]
    #[case(InstrumentFamily::Future, OrderSide::Buy, -1)]
    #[case(InstrumentFamily::Option, OrderSide::Sell, 1)]
    fn reduce_only_ioc_preview_checks_the_reconciled_holding_before_pricing(
        #[case] family: InstrumentFamily,
        #[case] side: OrderSide,
        #[case] sign: i64,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            financial::QuoteConvention,
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        let (mut item, mut terms) = crate::orders::tests::fixture();
        item.manifest.family = family;
        if family == InstrumentFamily::Future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
        }
        let init = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .client_order_id(ClientOrderId::from("exit"))
            .side(side)
            .quantity(Quantity::from(20))
            .price(Price::from("1.25"))
            .time_in_force(TimeInForce::Ioc)
            .reduce_only(true)
            .build()
            .init_event()
            .clone();
        let (_, batch) = DerivativeBatch::native_limits(
            OrderInstruction::LimitIoc,
            std::slice::from_ref(&init),
            std::slice::from_ref(&item),
        )
        .unwrap();
        let at = get_atomic_clock_realtime().get_time_ns();
        item.observed_at = at;
        let price = |held| batch.prepare(0, "account", &item, &terms, held, (at, 1));
        for held in [0, -30, 10, 21] {
            assert!(price(sign * held).is_err());
        }

        for held in [20, 30] {
            let order = price(sign * held).unwrap();
            assert_eq!(order.client_order_id(), init.client_order_id);
            assert_eq!(order.lots(), 2);
            assert_eq!(order.side(), side);
            assert_eq!(order.instruction(), OrderInstruction::LimitIoc);
            let holdings = HashMap::from([(terms.instrument, Decimal::from(sign * held))]);
            let quote = DerivativeOrderPreview {
                account_id: crate::tbank::Environment::Production
                    .account_id("account")
                    .unwrap(),
                instrument_id: terms.instrument,
                side,
                lots: 2,
                max_lots: 2,
                position_units: sign * held,
                projected_units: sign * (held - 20),
                commission: Money::from("0.01 RUB"),
                required_cash: Money::from("0.01 RUB"),
                remaining_cash: Money::from("9.99 RUB"),
                exchange_limit_orders: true,
                observed_at: at,
            };
            let verify = |order, quote, free| {
                batch.verify_ioc_wallet(
                    "account",
                    &holdings,
                    std::slice::from_ref(&item),
                    &[order],
                    &[quote],
                    free,
                )
            };
            let free = Money::from("10 RUB");
            verify(order.clone(), quote, free).unwrap();
            assert!(verify(order.clone(), quote, Money::from("11 RUB")).is_err());
            for case in 0..8 {
                let mut changed = quote;
                match case {
                    0 => changed.position_units += sign * 10,
                    1 => changed.projected_units += sign * 10,
                    2 => changed.max_lots = 1,
                    3 => changed.commission = Money::from("0 RUB"),
                    4 => changed.remaining_cash = Money::from("10.99 RUB"),
                    5 => changed.commission = Money::from("0.01 USD"),
                    6 => {
                        changed.account_id = crate::tbank::Environment::Production
                            .account_id("other")
                            .unwrap();
                    }
                    _ => changed.lots = 1,
                }
                assert!(
                    verify(order.clone(), changed, free).is_err(),
                    "accepted invalid IOC quote {case}"
                );
            }
            assert!(batch.commands[0].order_init.reduce_only);
            assert!(init.reduce_only);
            assert!(
                PreparedOrder::check_command(&batch.commands[0], terms.instrument, at).is_err()
            );
        }
        assert!(price(0).is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, "-1.25")]
    #[case(InstrumentFamily::Option, "1.25")]
    fn native_limit_preview_preserves_units_limit_and_identity(
        #[values(OrderInstruction::LimitIoc, OrderInstruction::LimitDay)]
        instruction: OrderInstruction,
        #[case] family: InstrumentFamily,
        #[case] limit: &str,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            financial::QuoteConvention,
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        use crate::order_journal::OrderJournal;

        let (mut item, mut terms) = crate::orders::tests::fixture();
        item.manifest.family = family;
        if family == InstrumentFamily::Future {
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
        }
        let (tif, other, wire) = match instruction {
            OrderInstruction::LimitIoc => (
                TimeInForce::Ioc,
                TimeInForce::Day,
                "TIME_IN_FORCE_FILL_AND_KILL",
            ),
            OrderInstruction::LimitDay => (TimeInForce::Day, TimeInForce::Ioc, "TIME_IN_FORCE_DAY"),
            _ => unreachable!(),
        };
        let init = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .client_order_id(ClientOrderId::from("native-ioc"))
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20))
            .price(Price::from(limit))
            .time_in_force(tif)
            .build()
            .init_event()
            .clone();
        let build = |init: &OrderInitialized| {
            DerivativeBatch::native_limits(
                instruction,
                std::slice::from_ref(init),
                std::slice::from_ref(&item),
            )
        };
        let (strategy, batch) = build(&init).unwrap();
        assert_eq!(strategy, init.strategy_id);
        assert_eq!(batch.requests[0].lots, 2);
        let mut refreshed = item.clone();
        let at = get_atomic_clock_realtime().get_time_ns();
        refreshed.observed_at = at;
        let order = batch
            .prepare(0, "account", &refreshed, &terms, 0, (at, 1))
            .unwrap();
        assert_eq!(order.client_order_id(), init.client_order_id);
        let standalone = batch.standalone_command().unwrap();
        assert_eq!(standalone.order_init.event_id, init.event_id);
        assert_eq!(standalone.command_id, order.request_id());
        assert!(
            DerivativeBatch::limits(&batch.requests)
                .standalone_command()
                .is_none()
        );
        assert_eq!(order.native_price(), init.price.map(|px| px.as_decimal()));
        assert_eq!(order.native_units(order.lots()).unwrap(), 20);
        let body = order.request_body().unwrap();
        assert_eq!(order.instruction(), instruction);
        assert_eq!(body["timeInForce"], wire);
        assert_eq!(body["quantity"], "2");
        assert_eq!(body["confirmMarginTrade"], false);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("preview.journal");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        let original = std::fs::read(&path).unwrap();
        batch.check_journal(&journal).unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), original);
        journal.admit_submit(order).unwrap();
        drop(journal);
        let journal = OrderJournal::reopen(&path, "account").unwrap();
        let (_, duplicate) = build(&init).unwrap();
        assert!(duplicate.check_journal(&journal).is_err());
        let mut reduction = init.clone();
        reduction.reduce_only = true;
        if instruction == OrderInstruction::LimitIoc && family == InstrumentFamily::Future {
            let (_, cover) = build(&reduction).unwrap();
            assert!(cover.check_journal(&journal).is_err());
            assert!(
                cover
                    .prepare(0, "account", &refreshed, &terms, 0, (at, 1))
                    .is_err()
            );
        } else {
            assert!(build(&reduction).is_err());
        }

        refreshed.manifest.mapping.lot_size = 5;
        terms.money.lot_size = Decimal::from(5);
        assert!(
            batch
                .prepare(0, "account", &refreshed, &terms, 0, (at, 1))
                .is_err()
        );

        let mut invalid = init.clone();
        invalid.quantity = Quantity::from("20.0");
        assert!(build(&invalid).is_err());
        invalid = init.clone();
        invalid.price = Some(Price::from(format!("{limit}0").as_str()));
        assert!(build(&invalid).is_err());
        invalid = init.clone();
        invalid.quantity = Quantity::from(11);
        assert!(build(&invalid).is_err());
        invalid = init.clone();
        invalid.time_in_force = other;
        assert!(build(&invalid).is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, OrderFunding::Margin)]
    #[case(InstrumentFamily::Option, OrderFunding::OwnFunds)]
    fn derivative_request_checks_identity_funding_and_native_units(
        #[case] family: InstrumentFamily,
        #[case] funding: OrderFunding,
    ) {
        let (item, _) = crate::orders::tests::fixture();
        let mut manifest = item.manifest;
        manifest.family = family;
        let mut request = ProductionOrderPreviewRequest {
            instrument_id: manifest.mapping.instrument,
            side: OrderSide::Buy,
            lots: 2,
            price: Decimal::ONE,
            funding,
        };
        assert_eq!(manifest.derivative_request_units(&request).unwrap(), 20);
        for lots in [0, -1, i64::MAX] {
            request.lots = lots;
            assert!(manifest.derivative_request_units(&request).is_err());
        }
        request.lots = 1;
        request.price = Decimal::ZERO;
        assert_eq!(
            manifest.derivative_request_units(&request).is_err(),
            family == InstrumentFamily::Option
        );
        request.price = Decimal::ONE;
        request.funding = if family == InstrumentFamily::Option {
            OrderFunding::Margin
        } else {
            OrderFunding::OwnFunds
        };
        assert!(manifest.derivative_request_units(&request).is_err());
        request.funding = funding;
        request.instrument_id = "OTHER.MOEX".parse().unwrap();
        assert!(manifest.derivative_request_units(&request).is_err());
    }

    #[rstest::rstest]
    fn derivative_positions_require_covered_options_and_separate_reversals() {
        use OrderSide::{Buy, Sell};
        assert_eq!(project(4, Sell, 2, 2, false, false).unwrap(), 2);
        assert_eq!(project(4, Sell, 4, 2, false, false).unwrap(), 0);
        assert_eq!(project(0, Sell, 2, 2, true, true).unwrap(), -2);
        assert_eq!(project(-4, Buy, 2, 2, true, false).unwrap(), -2);
        assert!(project(0, Sell, 2, 2, false, true).is_err());
        assert!(project(-2, Buy, 2, 2, false, true).is_err());
        assert!(project(-2, Sell, 2, 2, true, false).is_err());
        assert!(project(2, Sell, 4, 2, true, true).is_err());
        assert!(project(-2, Buy, 4, 2, true, true).is_err());
        assert!(project(1, Buy, 2, 2, true, true).is_err());
        assert!(project(i64::MAX, Buy, 1, 1, true, true).is_err());
        assert!(project(i64::MIN, Sell, 1, 1, true, true).is_err());
    }

    #[rstest::rstest]
    fn derivative_budget_rejects_reuse_and_proceeds() {
        let rub = |n| Money::from_decimal_exact(Decimal::new(n, 9), Currency::RUB()).unwrap();
        let free = rub(10_000_000_000);
        let margin = rub(6_000_000_001);
        let premium = rub(4_000_000_000);
        assert!(debit(debit(free, margin).unwrap(), premium).is_err());
        assert!(debit(debit(free, premium).unwrap(), margin).is_err());
        assert_eq!(
            debit(debit(free, margin).unwrap(), rub(3_999_999_999)).unwrap(),
            rub(0)
        );
        assert!(debit(free, rub(-1)).is_err());
    }
}

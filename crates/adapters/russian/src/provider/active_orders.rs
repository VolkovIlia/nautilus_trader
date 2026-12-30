//! Read-only broker order reports. A report never admits an external order
//! into the execution journal or establishes a fill.

use std::{collections::BTreeMap, time::Duration};

use nautilus_common::cache::Cache;
use nautilus_model::{
    enums::{LiquiditySide, OrderSide, OrderStatus, OrderType, TimeInForce},
    events::OrderEventAny,
    identifiers::{AccountId, ClientId, ClientOrderId, TradeId, TraderId, VenueOrderId},
    orders::{Order, OrderAny},
    reports::{ExecutionFillFact, FillCommission, OrderStatusReport},
    types::Quantity,
};

use super::*;
use crate::{
    history_recovery::opening_request_key,
    order_journal::OrderJournal,
    orders::{BrokerOrderObservation, OrderInstruction, PriceUnit, derivative_limit_price},
    reconciliation::read_active_orders,
    tbank::integer,
};

#[derive(Debug, PartialEq, Eq)]
struct ActiveLimit {
    venue: VenueOrderId,
    request: ClientOrderId,
    instrument: InstrumentId,
    accepted: UnixNanos,
    side: OrderSide,
    price: Price,
    quantity: Quantity,
    filled: Quantity,
}

// Copy only immutable broker acknowledgements. Never borrow the native
// cache during transport or use a strategy's unconfirmed intent as evidence.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ReconciledDays(HashMap<ClientOrderId, ActiveLimit>);

impl ReconciledDays {
    fn capture(cache: &Cache, trader: TraderId, account: AccountId) -> Self {
        let mut orders = HashMap::new();

        for order in cache.orders_open_refs(None, None, None, Some(&account), None) {
            if let Some(limit) = ActiveLimit::reconciled(&order, trader, account) {
                orders.insert(limit.request, limit);
            }
        }
        Self(orders)
    }

    pub(crate) fn capture_owned(
        cache: &Cache,
        trader: TraderId,
        client: ClientId,
        account: AccountId,
    ) -> anyhow::Result<Self> {
        let days = Self::capture(cache, trader, account);
        anyhow::ensure!(
            days.0.len() == cache.orders_open_count(None, None, None, Some(&account), None),
            "incomplete observer DAY recovery"
        );
        days.verify_routes(cache, client)?;
        Ok(days)
    }

    // The reverse index can retain old venue IDs after a replacement.
    // Only the current mapping may establish a working or canceled DAY.
    fn verify_routes(&self, cache: &Cache, client: ClientId) -> anyhow::Result<()> {
        let mut requests = HashSet::new();

        for limit in self.0.values() {
            anyhow::ensure!(
                cache.client_id(&limit.request) == Some(&client)
                    && cache.venue_order_id(&limit.request) == Some(&limit.venue)
                    && cache.client_order_id(&limit.venue) == Some(&limit.request)
                    && requests.insert(opening_request_key(limit.request.as_str())),
                "ambiguous or unowned observer DAY order"
            );
        }
        Ok(())
    }

    // History queries may revisit a DAY order after the engine has already
    // consumed its cancellation. Keep it out of the working reserve and
    // retain the original observation time across repeated broker checks.
    pub(crate) fn include_cancellations(
        &mut self,
        cache: &Cache,
        trader: TraderId,
        client: ClientId,
        account: AccountId,
        selected: impl Fn(&OrderAny) -> bool,
    ) -> anyhow::Result<HashMap<ClientOrderId, UnixNanos>> {
        let mut times = HashMap::new();

        for order in cache.orders_closed_refs(None, None, None, Some(&account), None) {
            if order.status() != OrderStatus::Canceled
                || cache.client_id(&order.client_order_id()) != Some(&client)
                || !selected(&order)
            {
                continue;
            }
            let Some(limit) = ActiveLimit::reconciled(&order, trader, account) else {
                continue;
            };
            anyhow::ensure!(
                times.insert(limit.request, order.ts_last()).is_none()
                    && self.0.insert(limit.request, limit).is_none(),
                "ambiguous retained DAY cancellation"
            );
        }
        self.verify_routes(cache, client)?;
        Ok(times)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    // Only the engine may materialize external orders. Reject collisions
    // with an unrelated local order before sending any report in the batch.
    pub(crate) fn should_publish(
        &self,
        cache: &Cache,
        report: &OrderStatusReport,
    ) -> anyhow::Result<bool> {
        let id = report
            .client_order_id
            .context("missing external DAY request")?;

        if let Some(prior) = self.0.get(&id) {
            anyhow::ensure!(
                prior.venue == report.venue_order_id && prior.instrument == report.instrument_id,
                "reconciled DAY identity changed"
            );
            return Ok(report.order_status == OrderStatus::Canceled);
        }
        anyhow::ensure!(
            report.order_status == OrderStatus::Accepted
                && report.filled_qty.is_zero()
                && !cache.order_exists(&id)
                && cache.venue_order_id(&id).is_none()
                && cache.client_order_id(&report.venue_order_id).is_none(),
            "external DAY conflicts with native order"
        );
        Ok(true)
    }

    // The broker reads on both sides of the wallet must independently
    // reproduce every native acceptance, including repeated purchases.
    pub(crate) fn covers_purchases(&self, reports: &[OrderStatusReport]) -> bool {
        self.purchase_requests(reports)
            .is_some_and(|requests| requests.len() == reports.len())
    }

    // Only unfilled cancellations may leave the collateral calculation.
    // Keep their identities in the coverage check until engine recovery.
    pub(crate) fn purchase_requests(
        &self,
        reports: &[OrderStatusReport],
    ) -> Option<HashSet<String>> {
        self.remaining_purchases(reports)
            .filter(|requests| !requests.is_empty())
    }

    fn remaining_purchases(&self, reports: &[OrderStatusReport]) -> Option<HashSet<String>> {
        if self.0.len() != reports.len() {
            return None;
        }
        let mut venues = HashSet::new();
        let mut requests = HashSet::new();

        for report in reports {
            let id = report.client_order_id?;
            let prior = self.0.get(&id)?;
            if report.venue_order_id != prior.venue
                || !venues.insert(prior.venue)
                || report.order_side != Some(prior.side)
                || report.instrument_id != prior.instrument
                || report.ts_accepted != prior.accepted
                || report.ts_accepted > report.ts_last
                || report.ts_last > report.ts_init
                || report.quantity != prior.quantity
                || report.price != Some(prior.price)
                || report.order_type != OrderType::Limit
                || report.time_in_force != TimeInForce::Day
                || report.reduce_only
                || report.post_only
                || !report.filled_qty.is_zero()
            {
                return None;
            }

            match report.order_status {
                OrderStatus::Accepted if prior.side == OrderSide::Buy => {
                    requests.insert(id.to_string());
                }
                OrderStatus::Canceled => {}
                _ => return None,
            }
        }
        Some(requests)
    }

    pub(crate) fn verify_startup_purchases(
        cache: &Cache,
        trader: TraderId,
        client: ClientId,
        account: AccountId,
        reports: &[OrderStatusReport],
    ) -> anyhow::Result<()> {
        let remaining = Self::verify_startup_orders(cache, trader, client, account, reports)?;
        anyhow::ensure!(!remaining.is_empty(), "missing working purchase");
        Ok(())
    }

    fn verify_startup_orders(
        cache: &Cache,
        trader: TraderId,
        client: ClientId,
        account: AccountId,
        reports: &[OrderStatusReport],
    ) -> anyhow::Result<HashSet<String>> {
        let prior = Self::capture_owned(cache, trader, client, account)?;
        anyhow::ensure!(
            reports.iter().all(|report| report.account_id == account),
            "unexpected observer DAY account"
        );
        prior
            .remaining_purchases(reports)
            .context("observer reports differ from retained DAY acceptances")
    }

    // A quiet account may still have native acceptances from before a
    // disconnect. Only a complete, client-owned cancellation set can
    // bridge that gap before the engine applies the terminal events.
    pub(crate) fn verify_startup_cancellations(
        cache: &Cache,
        trader: TraderId,
        client: ClientId,
        account: AccountId,
        reports: &[OrderStatusReport],
    ) -> anyhow::Result<()> {
        let remaining = Self::verify_startup_orders(cache, trader, client, account, reports)?;
        anyhow::ensure!(remaining.is_empty(), "unexpected working observer order");
        Ok(())
    }

    fn missing(&self, active: &BTreeMap<&str, &Value>) -> anyhow::Result<Vec<&ActiveLimit>> {
        let requests = active
            .values()
            .map(|row| identity(row, "orderRequestId").map(opening_request_key))
            .collect::<anyhow::Result<HashSet<_>>>()?;
        let mut missing = Vec::new();

        for prior in self.0.values() {
            if let Some(row) = active.get(prior.venue.as_str()) {
                anyhow::ensure!(
                    identity(row, "orderRequestId")? == prior.request.as_str(),
                    "active venue ID belongs to another reconciled request"
                );
            } else {
                anyhow::ensure!(
                    !requests.contains(&opening_request_key(prior.request.as_str())),
                    "reconciled request changed venue ID"
                );
                missing.push(prior);
            }
        }
        Ok(missing)
    }
}

fn identity<'a>(row: &'a Value, field: &str) -> anyhow::Result<&'a str> {
    let value = row[field]
        .as_str()
        .context("missing active order identity")?;
    anyhow::ensure!(
        !value.is_empty() && value.trim() == value && value.len() <= 128,
        "invalid active order identity"
    );
    Ok(value)
}

fn inventory(raw: &Value) -> anyhow::Result<BTreeMap<&str, &Value>> {
    let mut orders = BTreeMap::new();
    let mut requests = HashSet::new();

    for row in raw["orders"].as_array().context("missing active orders")? {
        let venue = identity(row, "orderId")?;
        let request = identity(row, "orderRequestId")?;
        anyhow::ensure!(
            orders.insert(venue, row).is_none() && requests.insert(opening_request_key(request)),
            "duplicate active order identity"
        );
    }
    Ok(orders)
}

// A list may omit trades. Every trade it does disclose must agree with
// the complete, independently repeated state for that venue order.
#[derive(Default)]
struct ActiveTrades(HashMap<TradeId, ExecutionFillFact>);

impl ActiveTrades {
    fn read(
        order: &ActiveLimit,
        account: AccountId,
        row: &Value,
        terms: &DatedTerms,
        listed: bool,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        let mut trades = HashMap::new();
        let mut units = Decimal::ZERO;
        let stages = match row.get("stages") {
            Some(value) => value
                .as_array()
                .context("invalid active stages")?
                .as_slice(),
            None if listed || order.filled.is_zero() => &[],
            None => anyhow::bail!("missing partial execution stages"),
        };

        for stage in stages {
            let trade_id = TradeId::new_checked(identity(stage, "tradeId")?)?;
            let lots = integer(&stage["quantity"])?;
            anyhow::ensure!(lots > 0, "nonpositive active trade lots");
            let qty = terms
                .money
                .lot_size
                .checked_mul(Decimal::from(lots))
                .context("active trade quantity overflow")?;
            units = units
                .checked_add(qty)
                .context("active trade total overflow")?;
            let last_qty = Quantity::from_decimal_dp(qty, order.quantity.precision)?;
            let quote = derivative_limit_price(
                stage["price"].clone(),
                terms,
                matches!(terms.money.quotation, QuoteConvention::Points { .. }),
                listed,
            )?;
            let last_px = Price::from_decimal_dp(quote, order.price.precision)?;
            let ts_event =
                try_datetime_to_unix_nanos(Timestamp::deserialize(&stage["executionTime"])?)?;
            anyhow::ensure!(
                last_qty.as_decimal() == qty
                    && last_px.as_decimal() == quote
                    && order.accepted <= ts_event
                    && ts_event <= at
                    && match order.side {
                        OrderSide::Buy => last_px <= order.price,
                        OrderSide::Sell => last_px >= order.price,
                    },
                "invalid active execution price, quantity or time"
            );
            let fact = ExecutionFillFact {
                account_id: account,
                instrument_id: order.instrument,
                venue_order_id: order.venue,
                client_order_id: Some(order.request),
                trade_id,
                order_side: order.side,
                last_qty,
                last_px,
                commission: FillCommission::Unknown,
                liquidity_side: LiquiditySide::NoLiquiditySide,
                venue_position_id: None,
                ts_event,
                ts_init: at,
            };
            fact.validate()?;
            anyhow::ensure!(
                trades.insert(trade_id, fact).is_none(),
                "duplicate active trade"
            );
        }
        let filled = order.filled.as_decimal();
        anyhow::ensure!(
            units == filled || listed && units < filled,
            "active trades differ from executed quantity"
        );
        Ok(Self(trades))
    }

    fn verify(&self, evidence: &Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            evidence.0.iter().all(|(id, fact)| self
                .0
                .get(id)
                .is_some_and(|prior| prior.same_execution(fact))),
            "active trade changed between broker reads"
        );
        Ok(())
    }

    fn append(
        self,
        facts: &mut Vec<ExecutionFillFact>,
        seen: &mut HashSet<(InstrumentId, TradeId)>,
        end: UnixNanos,
    ) -> anyhow::Result<()> {
        for mut fact in self.0.into_values() {
            anyhow::ensure!(
                fact.ts_init <= end && seen.insert((fact.instrument_id, fact.trade_id)),
                "stale or duplicate active execution"
            );
            fact.ts_init = end;
            facts.push(fact);
        }
        Ok(())
    }
}

impl ActiveLimit {
    fn reconciled(order: &OrderAny, trader: TraderId, account: AccountId) -> Option<Self> {
        let [
            OrderEventAny::Initialized(init),
            OrderEventAny::Accepted(ack),
            tail @ ..,
        ] = order.events_ref()
        else {
            return None;
        };

        match tail {
            [] if order.status() == OrderStatus::Accepted => {}
            [OrderEventAny::Canceled(event)]
                if order.status() == OrderStatus::Canceled
                    && event.reconciliation
                    && event.trader_id == trader
                    && event.account_id == Some(account)
                    && event.strategy_id == init.strategy_id
                    && event.instrument_id == init.instrument_id
                    && event.client_order_id == init.client_order_id
                    && event.venue_order_id == Some(ack.venue_order_id)
                    && event.ts_event >= ack.ts_event
                    && event.ts_event == order.ts_last() => {}
            _ => return None,
        }

        if !init.reconciliation
            || !ack.reconciliation
            || init.trader_id != trader
            || ack.trader_id != trader
            || ack.account_id != account
            || order.account_id() != Some(account)
            || init.client_order_id != ack.client_order_id
            || init.instrument_id != ack.instrument_id
            || init.strategy_id != ack.strategy_id
            || order.venue_order_id() != Some(ack.venue_order_id)
            || !order.filled_qty().is_zero()
            || init.order_type != OrderType::Limit
            || init.time_in_force != TimeInForce::Day
            || init.quote_quantity
            || init.post_only
            || init.reduce_only
            || init.emulation_trigger.is_some()
            || init.trigger_instrument_id.is_some()
            || init.contingency_type.is_some()
            || init.linked_order_ids.is_some()
            || init.display_qty.is_some()
            || init.exec_spawn_id.is_some()
            || init.exec_algorithm_params.is_some()
            || init.order_list_id.is_some()
            || init.parent_order_id.is_some()
            || init.exec_algorithm_id.is_some()
        {
            return None;
        }
        Some(Self {
            venue: ack.venue_order_id,
            request: init.client_order_id,
            instrument: init.instrument_id,
            accepted: ack.ts_event,
            side: init.order_side,
            price: init.price?,
            quantity: init.quantity,
            filled: order.filled_qty(),
        })
    }

    fn decode(
        row: &Value,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        listed: bool,
        at: UnixNanos,
        journal: Option<&OrderJournal>,
        prior: Option<&Self>,
    ) -> anyhow::Result<Self> {
        let requested = integer(&row["lotsRequested"])?;
        let filled = integer(&row["lotsExecuted"])?;
        anyhow::ensure!(
            (0..requested).contains(&filled)
                && row["executionReportStatus"]
                    == if filled == 0 {
                        "EXECUTION_REPORT_STATUS_NEW"
                    } else {
                        "EXECUTION_REPORT_STATUS_PARTIALLYFILL"
                    },
            "inconsistent active order quantity"
        );

        if filled == 0 {
            crate::orders::verify_unfilled_derivative_fields(row)?;
        }
        Self::decode_terms(row, item, terms, listed, at, journal, prior)
    }

    fn confirm_cancellation(
        &self,
        row: &Value,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(self.filled.is_zero(), "retained DAY order has executions");
        crate::orders::verify_empty_derivative_cancellation(row)?;
        Self::decode_terms(row, item, terms, false, at, None, Some(self))?;
        Ok(())
    }

    fn decode_terms(
        row: &Value,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        listed: bool,
        at: UnixNanos,
        journal: Option<&OrderJournal>,
        prior: Option<&Self>,
    ) -> anyhow::Result<Self> {
        let mapping = &item.manifest.mapping;
        let future = item.manifest.family == InstrumentFamily::Future;
        anyhow::ensure!(
            matches!(
                (item.manifest.family, terms.money.quotation),
                (InstrumentFamily::Future, QuoteConvention::Points { .. })
                    | (InstrumentFamily::Option, QuoteConvention::CurrencyPerUnit)
            ) && row["instrumentUid"] == mapping.uid
                && mapping.instrument == terms.instrument
                && terms.id == item.terms_id
                && terms.money.currency == Currency::RUB()
                && terms.money.lot_size == Decimal::from(mapping.lot_size)
                && terms.money.price_increment == item.min_price_increment,
            "active contract listing mismatch"
        );
        let tif = row.get("timeInForce");
        anyhow::ensure!(
            row["orderType"] == "ORDER_TYPE_LIMIT"
                && (tif.is_some_and(|v| v == "TIME_IN_FORCE_DAY")
                    || (listed || journal.is_some() || prior.is_some())
                        && tif.is_none_or(|v| v == "TIME_IN_FORCE_UNSPECIFIED")),
            "active contract requires confirmed DAY limit"
        );
        let side = match row["direction"].as_str() {
            Some("ORDER_DIRECTION_BUY") => OrderSide::Buy,
            Some("ORDER_DIRECTION_SELL") => OrderSide::Sell,
            _ => anyhow::bail!("invalid active order direction"),
        };
        let requested = integer(&row["lotsRequested"])?;
        let filled = integer(&row["lotsExecuted"])?;
        let quantity = |lots: i64| -> anyhow::Result<Quantity> {
            let units = lots
                .checked_mul(i64::from(mapping.lot_size))
                .context("active quantity overflow")?;
            let value = Decimal::from(units);
            let qty = Quantity::from_decimal_dp(value, mapping.size_precision)?;
            anyhow::ensure!(qty.as_decimal() == value, "inexact active quantity");
            Ok(qty)
        };
        let limit =
            derivative_limit_price(row["initialSecurityPrice"].clone(), terms, future, listed)?;
        let price = Price::from_decimal_dp(limit, mapping.price_precision)?;
        anyhow::ensure!(price.as_decimal() == limit, "inexact active order price");
        let accepted = try_datetime_to_unix_nanos(Timestamp::deserialize(&row["orderDate"])?)?;
        anyhow::ensure!(
            accepted.as_u64() > 0 && accepted <= at,
            "invalid active order date"
        );
        let request = identity(row, "orderRequestId")?;
        let client = if let Some(journal) = journal {
            let order = journal
                .order(
                    request
                        .parse()
                        .map_err(|_| anyhow::anyhow!("invalid active request ID"))?,
                )
                .context("unknown active request")?;
            anyhow::ensure!(
                order.instruction() == OrderInstruction::LimitDay && order.matches_listing(item),
                "active order differs from journal listing or instruction"
            );
            let observation =
                BrokerOrderObservation::decode_listed_derivative(order, row.clone(), terms, at)?;
            journal.validate_listed_order(&observation)?;
            order.client_order_id()
        } else {
            ClientOrderId::new_checked(request)?
        };
        let limit = Self {
            venue: VenueOrderId::new_checked(identity(row, "orderId")?)?,
            request: client,
            instrument: mapping.instrument,
            accepted,
            side,
            price,
            quantity: quantity(requested)?,
            filled: quantity(filled)?,
        };
        anyhow::ensure!(
            prior.is_none_or(|old| *old == limit),
            "active order differs from reconciled DAY"
        );
        Ok(limit)
    }

    fn state_query(
        &self,
        account: &str,
        item: &VerifiedInstrument,
        environment: Environment,
    ) -> Value {
        let unit = if item.manifest.family == InstrumentFamily::Future {
            PriceUnit::Points
        } else {
            PriceUnit::Currency
        };
        let mut query = json!({
            "accountId": account,
            "orderId": self.venue.as_str(),
            "orderIdType": "ORDER_ID_TYPE_EXCHANGE",
            "priceType": unit.wire(),
        });

        if environment == Environment::Production {
            query["orderDate"] = json!(self.accepted.to_datetime_utc().to_string());
        }
        query
    }

    fn report(&self, account: AccountId, at: UnixNanos) -> OrderStatusReport {
        let status = if self.filled.is_zero() {
            OrderStatus::Accepted
        } else {
            OrderStatus::PartiallyFilled
        };
        self.report_with_status(account, at, status)
    }

    fn report_with_status(
        &self,
        account: AccountId,
        at: UnixNanos,
        status: OrderStatus,
    ) -> OrderStatusReport {
        let mut report = OrderStatusReport::new(
            account,
            self.instrument,
            Some(self.request),
            self.venue,
            Some(self.side),
            OrderType::Limit,
            TimeInForce::Day,
            status,
            self.quantity,
            self.filled,
            self.accepted,
            at,
            at,
            None,
        );
        report.price = Some(self.price);
        report
    }
}

impl TBankClient {
    /// Confirm active futures and option DAY limits against two order lists
    /// and each individual state. Excludes stops and does not infer fills.
    /// An optional journal must cover every active order. It retains native
    /// client identities and the requested time in force when omitted by REST.
    ///
    /// # Errors
    /// Returns an error if orders change, terms are missing, an instrument
    /// is unsupported or the observation window expires.
    pub async fn active_derivative_order_reports(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        max_age_ns: u64,
        journal: Option<&OrderJournal>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.observed_limits(
            account,
            provider,
            max_age_ns,
            journal,
            &ReconciledDays::default(),
        )
        .await
    }

    /// Return active derivative DAY reports and their complete execution facts.
    /// Two individual state reads must agree on every partial trade. Aggregate
    /// fees do not establish per-trade commission. This read never settles fills.
    ///
    /// # Errors
    /// Returns an error if orders change, executions are incomplete,
    /// terms or identities conflict, or the observation window expires.
    pub async fn active_derivative_execution_snapshot(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        max_age_ns: u64,
        journal: Option<&OrderJournal>,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, Vec<ExecutionFillFact>)> {
        self.read_limits(
            account,
            provider,
            max_age_ns,
            journal,
            &ReconciledDays::default(),
            true,
        )
        .await
    }

    pub(crate) async fn observed_limits(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        max_age_ns: u64,
        journal: Option<&OrderJournal>,
        retained: &ReconciledDays,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let (reports, _) = self
            .read_limits(account, provider, max_age_ns, journal, retained, false)
            .await?;
        Ok(reports)
    }

    async fn read_limits(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        max_age_ns: u64,
        journal: Option<&OrderJournal>,
        retained: &ReconciledDays,
        with_trades: bool,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, Vec<ExecutionFillFact>)> {
        let account_id = self.scoped_account(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid active order age budget"
        );

        if let Some(journal) = journal {
            anyhow::ensure!(
                journal.account() == account
                    && journal.production_instrument().is_some()
                        == (self.environment() == Environment::Production),
                "active order journal account or environment mismatch"
            );
            journal.require_consistent_executions()?;
            anyhow::ensure!(
                journal.unconfirmed_replacement().is_none(),
                "unresolved replacement"
            );
        }
        provider.check_position_scope()?;
        provider.check_derivative_inventory()?;
        tokio::time::timeout(
            Duration::from_nanos(max_age_ns),
            self.confirm_active_limits(
                account_id,
                provider,
                max_age_ns,
                journal,
                retained,
                with_trades,
            ),
        )
        .await
        .context("active derivative order query timed out")?
    }

    async fn confirm_active_limits(
        &self,
        account_id: AccountId,
        provider: &TBankInstrumentUniverse,
        max_age_ns: u64,
        journal: Option<&OrderJournal>,
        retained: &ReconciledDays,
        with_trades: bool,
    ) -> anyhow::Result<(Vec<OrderStatusReport>, Vec<ExecutionFillFact>)> {
        let account = account_id.get_issuers_id();
        let now = || get_atomic_clock_realtime().get_time_ns();
        let start = now();
        let access = self.account_access(account).await?;
        let book = provider.current_book();
        let raw = read_active_orders(self, account).await?;
        let first_at = now();
        let first = inventory(&raw)?;
        let missing = retained.missing(&first)?;

        if let Some(journal) = journal {
            let pending = journal.pending();
            let requests: HashSet<_> = first
                .values()
                .map(|row| identity(row, "orderRequestId"))
                .collect::<anyhow::Result<_>>()?;
            anyhow::ensure!(
                pending.len() == requests.len()
                    && pending.iter().all(|id| requests.contains(id.as_str())),
                "active orders differ from pending journal requests"
            );
        }
        let mut recovered = HashMap::new();
        let mut verified = HashMap::new();
        let mut confirmed = Vec::with_capacity(first.len());
        let mut executions = HashMap::new();

        for row in first.values() {
            let id = provider.id_by_uid(identity(row, "instrumentUid")?)?;
            let item = match verified.entry(id) {
                std::collections::hash_map::Entry::Occupied(e) => e.into_mut(),
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert(provider.verify_contract(self, id).await?)
                }
            };
            let terms = book.resolve(id, item.observed_at, item.observed_at)?;
            let listed = ActiveLimit::decode(row, item, terms, true, first_at, journal, None)?;
            anyhow::ensure!(
                access.opened_at.is_none_or(|at| at <= listed.accepted),
                "order predates account"
            );
            let query = listed.state_query(account, item, self.environment());
            let state = self.order_state(query).await?;
            anyhow::ensure!(
                listed
                    == ActiveLimit::decode(
                        &state,
                        item,
                        terms,
                        false,
                        now(),
                        journal,
                        retained.0.get(&listed.request)
                    )?,
                "active order state changed"
            );

            let mut verify_progress = false;

            if let Some(journal) = journal {
                let request = journal
                    .request_for_client(listed.request)
                    .context("missing active request")?;

                if journal.latest(request).is_none() || !listed.filled.is_zero() {
                    let order = journal
                        .order(request)
                        .context("missing derivative intent")?;
                    let observation = BrokerOrderObservation::decode_listed_derivative(
                        order,
                        state.clone(),
                        terms,
                        now(),
                    )?;
                    anyhow::ensure!(
                        recovered.insert(request, observation).is_none(),
                        "duplicate recovered request"
                    );
                    verify_progress = true;
                }
            }

            // Even a status-only read must confirm every trade before it
            // can replace missing or incomplete local evidence for this read.
            if with_trades || verify_progress {
                let trades = ActiveTrades::read(&listed, account_id, &state, terms, false, now())?;
                trades.verify(&ActiveTrades::read(
                    &listed, account_id, row, terms, true, first_at,
                )?)?;
                executions.insert(listed.venue, trades);
            }
            confirmed.push((listed, verify_progress));
        }

        // The live engine follows an open-only omission with a targeted
        // query. Fail both reads closed until the venue confirms the outcome.
        for prior in &missing {
            anyhow::ensure!(
                access.opened_at.is_none_or(|at| at <= prior.accepted),
                "order predates account"
            );
            let id = prior.instrument;
            if let std::collections::hash_map::Entry::Vacant(e) = verified.entry(id) {
                e.insert(provider.verify_contract(self, id).await?);
            }
            let item = &verified[&id];
            let terms = book.resolve(id, item.observed_at, item.observed_at)?;
            let query = prior.state_query(account, item, self.environment());
            for _ in 0..2 {
                let state = self.order_state(query.clone()).await?;
                prior.confirm_cancellation(&state, item, terms, now())?;
            }
        }
        // Re-read after the first pass across the whole account. Equal lot
        // totals alone cannot rule out a changed trade ID or execution price.
        for (order, verify_progress) in &confirmed {
            if !*verify_progress && (!with_trades || order.filled.is_zero()) {
                continue;
            }
            let item = &verified[&order.instrument];
            let state = self
                .order_state(order.state_query(account, item, self.environment()))
                .await?;
            let at = now();
            let terms = book.resolve(order.instrument, at, at)?;
            let repeated = ActiveLimit::decode(&state, item, terms, false, at, journal, None)?;
            anyhow::ensure!(*order == repeated, "partial order changed");
            executions[&order.venue].verify(&ActiveTrades::read(
                order, account_id, &state, terms, false, at,
            )?)?;
        }
        let raw = read_active_orders(self, account).await?;
        let last = inventory(&raw)?;
        let end = now();
        anyhow::ensure!(
            first.keys().eq(last.keys())
                && start <= first_at
                && first_at <= end
                && end.as_u64() - start.as_u64() <= max_age_ns,
            "stale or changed order inventory"
        );

        let mut facts = Vec::new();
        let mut seen = HashSet::new();

        for (order, verify_progress) in &confirmed {
            let item = &verified[&order.instrument];
            let terms = book.resolve(order.instrument, end, end)?;
            anyhow::ensure!(
                *order
                    == ActiveLimit::decode(
                        last[order.venue.as_str()],
                        item,
                        terms,
                        true,
                        end,
                        journal,
                        None,
                    )?,
                "active order list changed"
            );

            if with_trades || *verify_progress {
                let trades = executions
                    .remove(&order.venue)
                    .context("missing active trade evidence")?;
                trades.verify(&ActiveTrades::read(
                    order,
                    account_id,
                    last[order.venue.as_str()],
                    terms,
                    true,
                    end,
                )?)?;

                trades.append(&mut facts, &mut seen, end)?;
            }
        }

        if let Some(journal) = journal {
            journal.verify_active_derivative_inventory(&recovered)?;
        }
        let mut reports: Vec<_> = confirmed
            .iter()
            .map(|(order, _)| order.report(account_id, end))
            .collect();

        for prior in missing {
            let terms = book.resolve(prior.instrument, end, end)?;
            anyhow::ensure!(
                terms.id == verified[&prior.instrument].terms_id,
                "canceled contract terms changed"
            );
            reports.push(prior.report_with_status(account_id, end, OrderStatus::Canceled));
        }
        facts.sort_unstable_by(|a, b| {
            (a.ts_event, a.instrument_id, a.trade_id.as_str()).cmp(&(
                b.ts_event,
                b.instrument_id,
                b.trade_id.as_str(),
            ))
        });
        Ok((reports, facts))
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::instruments::OptionContract;

    use super::*;

    fn state() -> Value {
        json!({
            "orderId":"venue-1","orderRequestId":"request-1","instrumentUid":"uid",
            "orderDate":"1970-01-01T00:00:00.000000012Z",
            "timeInForce":"TIME_IN_FORCE_DAY","orderType":"ORDER_TYPE_LIMIT",
            "direction":"ORDER_DIRECTION_SELL","lotsRequested":"2","lotsExecuted":"0",
            "executionReportStatus":"EXECUTION_REPORT_STATUS_NEW",
            "initialSecurityPrice":{"currency":"rub","units":"1","nano":250_000_000}
        })
    }

    #[rstest::rstest]
    fn partial_day_requires_complete_stable_trade_evidence(
        #[values(true, false)] future: bool,
        #[values(true, false)] buy: bool,
    ) {
        let (mut item, mut terms) = crate::orders::tests::fixture();
        let mut row = state();
        if buy {
            row["direction"] = json!("ORDER_DIRECTION_BUY");
        }
        let currency = if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            row["initialSecurityPrice"]["currency"] = json!("pt.");
            "pt."
        } else {
            item.manifest.family = InstrumentFamily::Option;
            "rub"
        };
        let account = Environment::Production.account_id("account").unwrap();
        let new = ActiveLimit::decode(&row, &item, &terms, false, 16.into(), None, None).unwrap();
        row["lotsRequested"] = json!("4");
        row["lotsExecuted"] = json!("3");
        row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
        row["executedCommission"] = json!({"currency":"rub","units":"1","nano":0});
        row["stages"] = json!([
            {"tradeId":"one","quantity":"1","executionTime":"1970-01-01T00:00:00.000000013Z",
                "price":{"currency":currency,"units":"1","nano":250_000_000}},
            {"tradeId":"two","quantity":"2","executionTime":"1970-01-01T00:00:00.000000014Z",
                "price":{"currency":currency,"units":"1","nano":if buy {240_000_000} else {260_000_000}}}
        ]);
        assert!(ActiveTrades::read(&new, account, &row, &terms, false, 16.into()).is_err());
        let order = ActiveLimit::decode(&row, &item, &terms, false, 16.into(), None, None).unwrap();
        let read = |state: &Value, listed| {
            ActiveTrades::read(&order, account, state, &terms, listed, 16.into())
        };
        let evidence = read(&row, false).unwrap();
        let fact = &evidence.0[&TradeId::from("two")];
        assert_eq!(fact.last_qty.as_decimal(), Decimal::from(20));
        assert_eq!(
            fact.last_px.as_decimal(),
            Decimal::new(if buy { 124 } else { 126 }, 2)
        );
        assert_eq!(fact.commission, FillCommission::Unknown);
        assert!(fact.clone().into_final_report().is_err());
        assert_eq!(fact.client_order_id, Some(order.request));
        assert_eq!(fact.ts_event, UnixNanos::from(14_u64));
        let mut facts = Vec::new();
        let mut seen = HashSet::new();
        assert!(
            read(&row, false)
                .unwrap()
                .append(&mut facts, &mut seen, 15.into())
                .is_err()
        );
        read(&row, false)
            .unwrap()
            .append(&mut facts, &mut seen, 17.into())
            .unwrap();
        assert_eq!(facts.len(), 2);
        assert!(
            facts
                .iter()
                .all(|fact| fact.ts_init == UnixNanos::from(17_u64))
        );
        let mut peer = row.clone();
        peer["orderId"] = json!("peer-venue");
        peer["orderRequestId"] = json!("peer-request");
        let peer_order =
            ActiveLimit::decode(&peer, &item, &terms, false, 16.into(), None, None).unwrap();
        let duplicate =
            ActiveTrades::read(&peer_order, account, &peer, &terms, false, 16.into()).unwrap();
        assert!(duplicate.append(&mut facts, &mut seen, 17.into()).is_err());
        let mut repeated = row.clone();
        repeated["stages"].as_array_mut().unwrap().reverse();
        evidence
            .verify(
                &ActiveTrades::read(&order, account, &repeated, &terms, false, 17.into()).unwrap(),
            )
            .unwrap();

        for (field, value) in [
            ("tradeId", json!("changed")),
            ("executionTime", json!("1970-01-01T00:00:00.000000015Z")),
            (
                "price",
                json!({"currency":currency,"units":"1","nano":250_000_000}),
            ),
        ] {
            let mut changed = row.clone();
            changed["stages"][1][field] = value;
            assert!(evidence.verify(&read(&changed, false).unwrap()).is_err());
        }

        for (field, value) in [
            ("quantity", json!("0")),
            ("quantity", json!("1")),
            ("quantity", json!("3")),
            ("tradeId", json!("one")),
            ("tradeId", json!(" ")),
            ("executionTime", json!("1970-01-01T00:00:00.000000011Z")),
            ("executionTime", json!("1970-01-01T00:00:00.000000017Z")),
            (
                "price",
                json!({"currency":"usd","units":"1","nano":250_000_000}),
            ),
            (
                "price",
                json!({"currency":currency,"units":"1","nano":250_000_001}),
            ),
            (
                "price",
                json!({"currency":currency,"units":"1","nano":if buy {260_000_000} else {240_000_000}}),
            ),
        ] {
            let mut changed = row.clone();
            changed["stages"][1][field] = value;
            assert!(read(&changed, false).is_err());
        }
        row["stages"].as_array_mut().unwrap().pop();
        assert!(read(&row, false).is_err());
        if future {
            row["stages"][0]["price"] = json!({"currency":"rub","units":"31","nano":250_000_000});
        }
        evidence.verify(&read(&row, true).unwrap()).unwrap();
        row.as_object_mut().unwrap().remove("stages");
        assert!(read(&row, false).is_err());
        evidence.verify(&read(&row, true).unwrap()).unwrap();
    }

    #[rstest::rstest]
    fn missing_day_requires_exact_unfilled_cancellation(#[values(true, false)] future: bool) {
        let (mut item, mut terms) = crate::orders::tests::fixture();
        let mut row = state();

        if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            row["initialSecurityPrice"]["currency"] = json!("pt.");
        } else {
            item.manifest.family = InstrumentFamily::Option;
        }
        let prior = ActiveLimit::decode(&row, &item, &terms, false, 16.into(), None, None).unwrap();
        let query = prior.state_query("account", &item, Environment::Production);
        assert_eq!(query["orderId"], row["orderId"]);
        assert_eq!(query["orderIdType"], "ORDER_ID_TYPE_EXCHANGE");
        assert_eq!(query["orderDate"], row["orderDate"]);
        assert_eq!(
            query["priceType"],
            if future {
                "PRICE_TYPE_POINT"
            } else {
                "PRICE_TYPE_CURRENCY"
            }
        );
        let retained = ReconciledDays(HashMap::from([(prior.request, prior)]));
        let list = json!({"orders":[row]});
        assert!(
            retained
                .missing(&inventory(&list).unwrap())
                .unwrap()
                .is_empty()
        );
        let mut alias = list;
        alias["orders"][0]["orderId"] = json!("another");
        assert!(retained.missing(&inventory(&alias).unwrap()).is_err());
        let missing = retained.missing(&BTreeMap::new()).unwrap();
        let [prior] = missing.as_slice() else {
            panic!("expected one missing DAY")
        };
        row.as_object_mut().unwrap().remove("timeInForce");
        row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_CANCELLED");
        row["stages"] = json!([]);
        row["initialCommission"] = json!({"currency":"rub","units":"1","nano":0});
        for key in [
            "executedCommission",
            "serviceCommission",
            "executedOrderPrice",
        ] {
            row[key] = json!({"currency":"rub","units":"0","nano":0});
        }
        let confirm = |row: &Value| prior.confirm_cancellation(row, &item, &terms, 17.into());
        confirm(&row).unwrap();
        assert!(
            ActiveLimit::decode(&row, &item, &terms, false, 17.into(), None, Some(prior)).is_err()
        );
        let account = Environment::Production.account_id("account").unwrap();
        let report = prior.report_with_status(account, 17.into(), OrderStatus::Canceled);
        assert_eq!(report.order_status, OrderStatus::Canceled);
        assert_eq!(report.ts_accepted, UnixNanos::from(12_u64));
        assert_eq!(report.ts_last, UnixNanos::from(17_u64));
        assert!(report.filled_qty.is_zero());

        for (key, value) in [
            ("orderId", json!("different")),
            ("orderRequestId", json!("another")),
            ("instrumentUid", json!("other")),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_AND_KILL")),
            (
                "executionReportStatus",
                json!("EXECUTION_REPORT_STATUS_NEW"),
            ),
            (
                "executionReportStatus",
                json!("EXECUTION_REPORT_STATUS_FILL"),
            ),
            ("lotsExecuted", json!("1")),
            ("lotsExecuted", Value::Null),
            ("stages", json!([{}])),
            ("stages", Value::Null),
            (
                "executedOrderPrice",
                json!({"currency":"rub","units":"1","nano":0}),
            ),
            (
                "serviceCommission",
                json!({"currency":"usd","units":"0","nano":0}),
            ),
            (
                "executedCommission",
                json!({"currency":"rub","units":"0","nano":1}),
            ),
            ("executedCommission", Value::Null),
        ] {
            let mut changed = row.clone();
            changed[key] = value;
            assert!(confirm(&changed).is_err(), "{key}");
        }
    }

    #[rstest::rstest]
    fn unfilled_day_rejects_contradictory_execution_fields(
        #[values(false, true)] listed: bool,
        #[values(false, true)] future: bool,
    ) {
        let (mut item, mut terms) = crate::orders::tests::fixture();
        let mut row = state();

        if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };

            if listed {
                row["initialSecurityPrice"]["units"] = json!("31");
            } else {
                row["initialSecurityPrice"]["currency"] = json!("pt.");
            }
        } else {
            item.manifest.family = InstrumentFamily::Option;
        }
        let decode =
            |row: &Value| ActiveLimit::decode(row, &item, &terms, listed, 16.into(), None, None);
        let expected = decode(&row).unwrap();
        row["initialCommission"] = json!({"currency":"rub","units":"1"});
        row["totalOrderAmount"] = json!({"currency":"rub","units":"25"});
        row["stages"] = json!([]);
        for field in [
            "executedOrderPrice",
            "executedCommission",
            "serviceCommission",
        ] {
            row[field] = json!({"currency":"rub","units":"0","nano":0});
            assert_eq!(decode(&row).unwrap(), expected);
            for invalid in [
                json!({"currency":"rub","nano":1}),
                json!({"currency":"rub","nano":-1}),
                json!({"currency":"usd","units":"0"}),
                json!(null),
            ] {
                let mut changed = row.clone();
                changed[field] = invalid;
                assert!(decode(&changed).is_err(), "{field}");
            }
        }

        for invalid in [json!([{"quantity":"1"}]), json!(null), json!({})] {
            row["stages"] = invalid;
            assert!(decode(&row).is_err());
        }
    }

    #[rstest::rstest]
    fn active_contract_reports_match_units_and_currency(
        #[values(true, false)] future: bool,
        #[values(true, false)] partial: bool,
    ) {
        let (mut item, mut terms) = crate::orders::tests::fixture();
        let mut row = state();
        let mut list = row.clone();
        list.as_object_mut().unwrap().remove("timeInForce");

        if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            row["initialSecurityPrice"]["currency"] = json!("pt.");
            list["initialSecurityPrice"]["units"] = json!("31");
        } else {
            item.manifest.family = InstrumentFamily::Option;
        }

        if partial {
            for wire in [&mut row, &mut list] {
                wire["lotsExecuted"] = json!("1");
                wire["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
            }
        }
        let decode = |row: &Value, listed| {
            ActiveLimit::decode(row, &item, &terms, listed, 16.into(), None, None)
        };
        let limit = decode(&row, false).unwrap();
        assert_eq!(decode(&list, true).unwrap(), limit);
        assert!(decode(&list, false).is_err());
        let account = Environment::Production.account_id("account").unwrap();
        let report = limit.report(account, 17.into());
        assert_eq!(report.quantity.as_decimal(), Decimal::from(20));
        assert_eq!(
            report.filled_qty.as_decimal(),
            Decimal::from(if partial { 10 } else { 0 })
        );
        assert_eq!(report.price.unwrap().as_decimal(), Decimal::new(125, 2));
        assert_eq!(
            report.order_status,
            if partial {
                OrderStatus::PartiallyFilled
            } else {
                OrderStatus::Accepted
            }
        );
        assert_eq!(report.ts_accepted, UnixNanos::from(12_u64));
        assert_eq!(report.time_in_force, TimeInForce::Day);
        list["initialSecurityPrice"]["nano"] = json!(250_000_001);
        assert!(decode(&list, true).is_err());
    }

    fn option_instrument(terms: &DatedTerms) -> OptionContract {
        use nautilus_model::{
            enums::{AssetClass, OptionKind},
            identifiers::Symbol,
        };

        OptionContract::builder()
            .instrument_id(terms.instrument)
            .raw_symbol(Symbol::from("TEST"))
            .asset_class(AssetClass::Equity)
            .underlying("TEST".into())
            .option_kind(OptionKind::Call)
            .strike_price(Price::from("100"))
            .strike_currency(Currency::RUB())
            .settlement_currency(Currency::RUB())
            .quote_currency(Currency::RUB())
            .activation_ns(1.into())
            .expiration_ns(1_000.into())
            .price_precision(2)
            .price_increment(Price::from("0.01"))
            .multiplier(Quantity::from(1))
            .lot_size(Quantity::from(10))
            .ts_event(1.into())
            .ts_init(1.into())
            .build()
            .unwrap()
    }

    #[rstest::rstest]
    fn observer_publishes_only_new_acceptances_and_known_cancellations() {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{clock::VirtualClock, messages::execution::ExecutionReport};
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::instruments::InstrumentAny;

        let (mut item, terms) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Option;
        let option = option_instrument(&terms);
        let cache = Rc::new(RefCell::new(Cache::default()));
        cache
            .borrow_mut()
            .add_instrument(InstrumentAny::OptionContract(option))
            .unwrap();
        let mut engine = ExecutionEngine::new(
            Rc::new(RefCell::new(VirtualClock::new())),
            cache.clone(),
            None,
        );
        let prior =
            ActiveLimit::decode(&state(), &item, &terms, false, 16.into(), None, None).unwrap();
        let account = Environment::Production.account_id("account").unwrap();
        let active = prior.report(account, 17.into());
        let canceled = prior.report_with_status(account, 18.into(), OrderStatus::Canceled);
        let empty = ReconciledDays::default();
        assert!(empty.should_publish(&cache.borrow(), &active).unwrap());
        assert!(empty.should_publish(&cache.borrow(), &canceled).is_err());
        engine.reconcile_execution_report(&ExecutionReport::Order(Box::new(active.clone())));
        let id = prior.request;
        let trader = cache.borrow().order(&id).unwrap().trader_id();
        let known = ReconciledDays::capture(&cache.borrow(), trader, account);
        assert_eq!(known.0.get(&id), Some(&prior));
        assert!(!known.should_publish(&cache.borrow(), &active).unwrap());
        assert!(known.should_publish(&cache.borrow(), &canceled).unwrap());
        let mut alias = canceled.clone();
        alias.venue_order_id = VenueOrderId::from("other");
        assert!(known.should_publish(&cache.borrow(), &alias).is_err());
        engine.reconcile_execution_report(&ExecutionReport::Order(Box::new(canceled)));
        let cache = cache.borrow();
        let order = cache.order(&id).unwrap();
        assert_eq!(order.status(), OrderStatus::Canceled);
        assert!(order.filled_qty().is_zero());
        assert!(ReconciledDays::capture(&cache, trader, account).is_empty());
        assert!(empty.should_publish(&cache, &active).is_err());
    }

    #[rstest::rstest]
    fn retained_purchases_cover_each_acceptance_once(#[values(true, false)] buy: bool) {
        let (mut item, terms) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Option;
        let mut row = state();
        if buy {
            row["direction"] = json!("ORDER_DIRECTION_BUY");
        }
        let decode = |row: &Value| {
            ActiveLimit::decode(row, &item, &terms, false, 16.into(), None, None).unwrap()
        };
        let first = decode(&row);
        row["orderId"] = json!("other");
        row["orderRequestId"] = json!("other");
        let second = decode(&row);
        let account = Environment::Production.account_id("account").unwrap();
        let reports = [
            second.report(account, 17.into()),
            first.report(account, 18.into()),
        ];
        let prior = ReconciledDays(HashMap::from([
            (first.request, first),
            (second.request, second),
        ]));
        assert_eq!(prior.covers_purchases(&reports), buy);
        assert!(!prior.covers_purchases(&reports[..1]));
        let mut changed = reports.clone();
        changed[0] = reports[1].clone();
        assert!(!prior.covers_purchases(&changed));
        changed[0] = reports[0].clone();
        changed[0].order_status = OrderStatus::Canceled;
        assert!(!prior.covers_purchases(&changed));
        let mut partial = reports;
        partial[1].filled_qty = Quantity::from(10);
        assert!(!prior.covers_purchases(&partial));
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn restart_applies_only_owned_confirmed_day_cancellations(
        #[values(false, true)] buy: bool,
    ) {
        check_retained_day_restart(buy, false).await;
    }

    #[rstest::rstest]
    #[tokio::test]
    async fn restart_keeps_only_the_surviving_purchase() {
        check_retained_day_restart(true, true).await;
    }

    async fn check_retained_day_restart(buy: bool, mixed: bool) {
        use std::{cell::RefCell, rc::Rc};

        use nautilus_common::{
            cache::CacheView, clock::VirtualClock, factories::ExecutionClientFactory,
            msgbus::get_message_bus,
        };
        use nautilus_execution::engine::ExecutionEngine;
        use nautilus_model::instruments::InstrumentAny;

        use crate::execution_client::{
            TBankProductionExecutionConfig, TBankProductionExecutionFactory,
            TBankReconciliationConfig,
        };

        let (mut item, terms) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Option;
        let mut row = state();
        if buy {
            row["direction"] = json!("ORDER_DIRECTION_BUY");
        }
        let first = ActiveLimit::decode(&row, &item, &terms, false, 16.into(), None, None).unwrap();
        row["orderId"] = json!("venue-2");
        row["orderRequestId"] = json!("request-2");
        let second =
            ActiveLimit::decode(&row, &item, &terms, false, 16.into(), None, None).unwrap();
        let option = option_instrument(&terms);
        let dir = tempfile::tempdir().unwrap();
        let config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".into(),
                journal_path: dir.path().join("production.jsonl"),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item],
            },
            terms: vec![terms],
            max_age_ns: 100,
            instrument: first.instrument,
            additional_instruments: Vec::new(),
        };
        config.create_journal().unwrap();
        let account = Environment::Production.account_id("account").unwrap();
        let trader = get_message_bus().borrow().trader_id;
        let client = ClientId::from("TBANK");
        let start = || {
            let cache = Rc::new(RefCell::new(Cache::default()));
            cache
                .borrow_mut()
                .add_instrument(InstrumentAny::OptionContract(option.clone()))
                .unwrap();
            let clock = Rc::new(RefCell::new(VirtualClock::new()));
            let adapter = TBankProductionExecutionFactory
                .create(
                    trader,
                    "TBANK",
                    &config,
                    CacheView::new(cache.clone()),
                    clock.clone(),
                )
                .unwrap();
            let mut engine = ExecutionEngine::new(clock, cache.clone(), None);
            engine.register_client(adapter).unwrap();
            (engine, cache)
        };
        let (mut original, old) = start();
        let limits = [&first, &second];
        for limit in limits {
            original.reconcile_order_status_report(&limit.report(account, 17.into()));
        }
        drop(original);
        let (mut engine, cache) = start();

        for limit in limits {
            let old = old.borrow();
            let source = old.client_id(&limit.request).copied();
            assert_eq!(source, Some(client));
            let order = old.order(&limit.request).unwrap();
            let restored =
                OrderAny::from_events(order.events().into_iter().cloned().collect()).unwrap();
            let mut cache = cache.borrow_mut();
            cache.add_order(restored, None, source, false).unwrap();
            cache
                .add_venue_order_id(&limit.request, &limit.venue, false)
                .unwrap();
        }
        let active = limits.map(|order| order.report(account, 17.into()));
        let prior = ReconciledDays::capture(&cache.borrow(), trader, account);
        assert_eq!(prior.covers_purchases(&active), buy);
        if buy {
            engine
                .recover_retained_order_acceptance(client, &active, &[])
                .unwrap();
            engine
                .recover_retained_execution_source(client, Vec::new())
                .unwrap();
            engine
                .recover_retained_order_terminal(client, &active)
                .unwrap();
            assert_eq!(
                ReconciledDays::capture(&cache.borrow(), trader, account),
                prior
            );
        }
        let reports =
            limits.map(|order| order.report_with_status(account, 18.into(), OrderStatus::Canceled));
        let verify = |client, reports: &[OrderStatusReport]| {
            ReconciledDays::verify_startup_cancellations(
                &cache.borrow(),
                trader,
                client,
                account,
                reports,
            )
        };
        assert!(verify(client, &reports[..1]).is_err());
        assert!(verify(ClientId::from("OTHER"), &reports).is_err());
        for changed in [first.report(account, 17.into()), reports[1].clone()] {
            assert!(verify(client, &[changed, reports[1].clone()]).is_err());
        }
        let mut conflict = reports.clone();
        conflict[0].ts_accepted = 13.into();
        assert!(verify(client, &conflict).is_err());
        let mut partial = reports.clone();
        partial[1].filled_qty = Quantity::from(10);
        assert!(verify(client, &partial).is_err());
        verify(client, &reports).unwrap();

        let mut reports = &reports[..];
        if mixed {
            let batch = [reports[0].clone(), active[1].clone()];
            let check = |client, rows: &[OrderStatusReport]| {
                ReconciledDays::verify_startup_purchases(
                    &cache.borrow(),
                    trader,
                    client,
                    account,
                    rows,
                )
            };
            assert!(verify(client, &batch).is_err());
            assert!(!prior.covers_purchases(&batch));
            assert_eq!(
                prior.purchase_requests(&batch),
                Some(HashSet::from([second.request.to_string()]))
            );
            assert_ne!(
                prior.purchase_requests(&batch),
                prior.purchase_requests(&[active[0].clone(), reports[1].clone()])
            );
            assert!(check(client, &reports[..1]).is_err());
            assert!(check(client, reports).is_err());
            assert!(check(ClientId::from("OTHER"), &batch).is_err());
            assert!(check(client, &[active[1].clone(), active[1].clone()]).is_err());
            let mut changed = batch.clone();
            changed[0].filled_qty = Quantity::from(10);
            assert!(check(client, &changed).is_err());
            changed = batch.clone();
            changed[0].ts_accepted = 13.into();
            assert!(check(client, &changed).is_err());
            changed = batch.clone();
            changed[1].account_id = AccountId::from("OTHER-001");
            assert!(check(client, &changed).is_err());
            check(client, &batch).unwrap();
            check(client, &[active[1].clone(), reports[0].clone()]).unwrap();

            for _ in 0..2 {
                engine
                    .recover_retained_order_acceptance(client, &batch, &[])
                    .unwrap();
                engine
                    .recover_retained_execution_source(client, Vec::new())
                    .unwrap();
                engine
                    .recover_retained_order_terminal(client, &batch)
                    .unwrap();
            }
            assert!(check(client, &batch).is_err());
            assert!(
                ReconciledDays::capture(&cache.borrow(), trader, account)
                    .covers_purchases(&active[1..])
            );
            assert_eq!(
                cache.borrow().order(&first.request).unwrap().status(),
                OrderStatus::Canceled
            );
            reports = &reports[1..];
            verify(client, reports).unwrap();
        }

        for _ in 0..2 {
            engine
                .recover_retained_order_acceptance(client, reports, &[])
                .unwrap();
            engine
                .recover_retained_execution_source(client, Vec::new())
                .unwrap();
            engine
                .recover_retained_order_terminal(client, reports)
                .unwrap();
        }
        assert!(verify(client, reports).is_err());
        verify(client, &[]).unwrap();
        let cache = cache.borrow();
        let mut restored = Cache::default();

        for limit in limits {
            let order = cache.order(&limit.request).unwrap();
            let replay =
                OrderAny::from_events(order.events().into_iter().cloned().collect()).unwrap();
            restored
                .add_order(replay, None, Some(client), false)
                .unwrap();
            restored
                .add_venue_order_id(&limit.request, &limit.venue, false)
                .unwrap();
        }

        for source in [&*cache, &restored] {
            let mut days = ReconciledDays::capture(source, trader, account);
            assert!(days.is_empty());
            assert!(
                days.include_cancellations(
                    source,
                    trader,
                    ClientId::from("OTHER"),
                    account,
                    |_| true
                )
                .unwrap()
                .is_empty()
            );
            let times = days
                .include_cancellations(source, trader, client, account, |_| true)
                .unwrap();
            assert_eq!(times.len(), 2);
            for limit in limits {
                assert_eq!(times[&limit.request], UnixNanos::from(18_u64));
                assert_eq!(days.0.get(&limit.request), Some(limit));
            }
            assert!(
                days.include_cancellations(source, trader, client, account, |_| true)
                    .is_err()
            );
        }

        restored
            .add_venue_order_id(&first.request, &VenueOrderId::from("replacement"), true)
            .unwrap();
        let mut days = ReconciledDays::default();
        assert!(
            days.include_cancellations(&restored, trader, client, account, |_| true)
                .is_err()
        );

        for limit in limits {
            let order = cache.order(&limit.request).unwrap();
            assert_eq!(order.status(), OrderStatus::Canceled);
            assert!(order.filled_qty().is_zero());
            assert_eq!(order.events_ref().len(), 3);
            assert!(
                matches!(order.last_event(),OrderEventAny::Canceled(event) if event.reconciliation)
            );
        }
    }

    #[rstest::rstest]
    fn observer_day_requires_current_routes_and_distinct_requests() {
        use nautilus_core::UUID4;
        use nautilus_model::{events::OrderAccepted, orders::OrderTestBuilder};

        let account = Environment::Production.account_id("account").unwrap();
        let client = ClientId::from("TBANK");
        let mut cache = Cache::default();
        let request = ClientOrderId::from("abcdefab-1234-4abc-8123-abcdefabcdef");
        let venue = VenueOrderId::from("venue-1");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(InstrumentId::from("FUT.MOEX"))
            .client_order_id(request)
            .side(OrderSide::Buy)
            .quantity(Quantity::from(20_u64))
            .price(Price::from("1.25"))
            .time_in_force(TimeInForce::Day)
            .build();
        let mut init = order.init_event().clone();
        init.reconciliation = true;
        let trader = init.trader_id;
        let add = |cache: &mut Cache, id, venue| {
            let mut init = init.clone();
            init.client_order_id = id;
            let accepted = OrderAccepted::new(
                trader,
                init.strategy_id,
                init.instrument_id,
                id,
                venue,
                account,
                UUID4::new(),
                12.into(),
                15.into(),
                true,
                None,
            );
            let order = OrderAny::from_events(vec![
                OrderEventAny::Initialized(init),
                OrderEventAny::Accepted(accepted),
            ])
            .unwrap();
            cache.add_order(order, None, Some(client), false).unwrap();
            cache.add_venue_order_id(&id, &venue, false).unwrap();
        };
        let capture = |cache: &Cache| ReconciledDays::capture_owned(cache, trader, client, account);
        add(&mut cache, request, venue);
        assert_eq!(capture(&cache).unwrap().0.len(), 1);
        assert!(
            ReconciledDays::capture_owned(&cache, trader, ClientId::from("OTHER"), account)
                .is_err()
        );
        cache
            .add_venue_order_id(&request, &VenueOrderId::from("replacement"), true)
            .unwrap();
        assert_eq!(cache.client_order_id(&venue), Some(&request));
        assert!(capture(&cache).is_err());
        cache.add_venue_order_id(&request, &venue, true).unwrap();
        assert!(capture(&cache).is_ok());
        add(
            &mut cache,
            ClientOrderId::from("ABCDEFAB-1234-4ABC-8123-ABCDEFABCDEF"),
            VenueOrderId::from("venue-2"),
        );
        assert!(capture(&cache).is_err());
    }

    #[rstest::rstest]
    fn native_day_evidence_requires_the_original_reconciled_acceptance(
        #[values(false, true)] reconciled_init: bool,
        #[values(false, true)] reconciled_ack: bool,
        #[values(false, true)] iceberg: bool,
    ) {
        use nautilus_core::UUID4;
        use nautilus_model::{events::OrderAccepted, orders::OrderTestBuilder};

        let (mut item, terms) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Option;
        let account = Environment::Production.account_id("account").unwrap();
        let request = ClientOrderId::from("request-1");
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .client_order_id(request)
            .side(OrderSide::Sell)
            .quantity(Quantity::from(20_u64))
            .price(Price::from("1.25"))
            .time_in_force(TimeInForce::Day)
            .build();
        let mut init = order.init_event().clone();
        init.reconciliation = reconciled_init;
        init.display_qty = iceberg.then_some(Quantity::from(10_u64));
        let trader = init.trader_id;
        let accepted = OrderAccepted::new(
            trader,
            init.strategy_id,
            init.instrument_id,
            request,
            VenueOrderId::from("venue-1"),
            account,
            UUID4::new(),
            12.into(),
            15.into(),
            reconciled_ack,
            None,
        );
        let order = OrderAny::from_events(vec![
            OrderEventAny::Initialized(init),
            OrderEventAny::Accepted(accepted),
        ])
        .unwrap();
        let mut cache = Cache::default();
        cache.add_order(order, None, None, false).unwrap();
        let retained = ReconciledDays::capture(&cache, trader, account);
        assert!(
            ReconciledDays::capture(&cache, TraderId::from("OTHER-001"), account)
                .0
                .is_empty()
        );
        assert!(
            ReconciledDays::capture(
                &cache,
                trader,
                Environment::Sandbox.account_id("account").unwrap()
            )
            .0
            .is_empty()
        );
        let external = ActiveLimit::decode(&state(), &item, &terms, false, 16.into(), None, None)
            .unwrap()
            .report(account, 17.into());
        assert!(
            ReconciledDays::default()
                .should_publish(&cache, &external)
                .is_err()
        );
        let mut row = state();
        row.as_object_mut().unwrap().remove("timeInForce");
        let decode = |row: &Value| {
            ActiveLimit::decode(
                row,
                &item,
                &terms,
                false,
                16.into(),
                None,
                retained.0.get(&request),
            )
        };
        let confirmed = reconciled_init && reconciled_ack && !iceberg;
        assert_eq!(decode(&row).is_ok(), confirmed);
        let mut alias = state();
        alias["orderRequestId"] = json!("foreign");
        let raw = json!({"orders":[alias]});
        assert_eq!(
            retained.missing(&inventory(&raw).unwrap()).is_err(),
            confirmed
        );

        for (field, value) in [
            ("orderId", json!("other")),
            ("orderRequestId", json!("other")),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_AND_KILL")),
            ("orderDate", json!("1970-01-01T00:00:00.000000013Z")),
            ("lotsRequested", json!("1")),
            ("direction", json!("ORDER_DIRECTION_BUY")),
            (
                "initialSecurityPrice",
                json!({"currency":"rub","units":"2"}),
            ),
        ] {
            let mut changed = row.clone();
            changed[field] = value;
            assert!(decode(&changed).is_err(), "{field}");
        }
    }

    #[rstest::rstest]
    fn active_trade_matches_retained_class_execution_after_restart(
        #[values(true, false)] future: bool,
    ) {
        use nautilus_core::UUID4;

        use crate::orders::PreparedOrder;

        let (mut item, mut terms) = crate::orders::tests::fixture();
        let mut row = state();
        let currency = if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            row["initialSecurityPrice"]["currency"] = json!("pt.");
            "pt."
        } else {
            item.manifest.family = InstrumentFamily::Option;
            "rub"
        };
        let request = UUID4::new();
        let client = ClientOrderId::from("native");
        let account = Environment::Sandbox.account_id("account").unwrap();
        let order = PreparedOrder::prepare(
            "account",
            request,
            client,
            &item,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(125, 2)),
            11.into(),
            5,
        )
        .unwrap();
        row.as_object_mut().unwrap().remove("timeInForce");
        row["direction"] = json!("ORDER_DIRECTION_BUY");
        row["orderRequestId"] = json!(request.to_string());
        row["lotsExecuted"] = json!("1");
        row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
        row["stages"] = json!([{"tradeId":"one","quantity":"1","executionTime":"1970-01-01T00:00:00.000000013Z",
            "price":{"currency":currency,"units":"1","nano":240_000_000}}]);
        let obs = BrokerOrderObservation::decode_listed_derivative(
            &order,
            row.clone(),
            &terms,
            14.into(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        journal.observe(obs).unwrap();
        drop(journal);

        let prior = std::fs::read(&path).unwrap();
        let retained = OrderJournal::read_scoped(&path, "account", None).unwrap();
        retained.verify_private_recovery_inventory().unwrap();
        let expected = crate::reports::sandbox_class_facts(
            account,
            retained.order(request).unwrap(),
            retained.latest(request).unwrap(),
            &retained.complete_execution_prefix(request).unwrap(),
            &item,
            &terms,
        )
        .unwrap();
        let decode = |row: &Value| {
            ActiveLimit::decode(row, &item, &terms, false, 16.into(), Some(&retained), None)
        };
        let limit = decode(&row).unwrap();
        let trades = ActiveTrades::read(&limit, account, &row, &terms, false, 16.into()).unwrap();
        let fact = &trades.0[&TradeId::from("one")];
        assert_eq!(fact.client_order_id, Some(client));
        assert_eq!(expected.len(), 1);
        assert!(expected[0].same_execution(fact));
        assert_eq!(expected[0].commission, fact.commission);
        row["stages"][0]["price"]["nano"] = json!(230_000_000);
        assert!(decode(&row).is_err());
        drop(retained);
        assert_eq!(std::fs::read(&path).unwrap(), prior);
    }

    #[rstest::rstest]
    fn active_derivative_private_recovery_is_read_only(
        #[values(true, false)] future: bool,
        #[values(true, false)] lost_ack: bool,
        #[values(true, false)] order_stream: bool,
    ) {
        use nautilus_core::UUID4;

        use crate::{
            orders::{BrokerOrderStatus, PreparedOrder},
            private_stream::{PrivateOrderState, PrivateTrade, PrivateTradeBatch},
        };

        let (mut item, mut terms) = crate::orders::tests::fixture();
        let mut row = state();
        let currency = if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            row["initialSecurityPrice"]["currency"] = json!("pt.");
            "pt."
        } else {
            item.manifest.family = InstrumentFamily::Option;
            "rub"
        };
        let request = UUID4::new();
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("native"),
            &item,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(30),
            Some(Decimal::new(125, 2)),
            11.into(),
            5,
        )
        .unwrap();
        row["orderRequestId"] = json!(request.to_string());
        row["lotsRequested"] = json!("3");
        row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
        row["lotsExecuted"] = json!("2");
        row["stages"] = json!([
            {"tradeId":"one","quantity":"1","executionTime":"1970-01-01T00:00:00.000000013Z",
                "price":{"currency":currency,"units":"1","nano":260_000_000}},
            {"tradeId":"two","quantity":"1","executionTime":"1970-01-01T00:00:00.000000014Z",
                "price":{"currency":currency,"units":"1","nano":270_000_000}},
        ]);
        let obs = BrokerOrderObservation::decode_listed_derivative(
            &order,
            row.clone(),
            &terms,
            18.into(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("late-stream");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order.clone()).unwrap();

        if !lost_ack {
            let mut first = obs.clone();
            first.lots_executed = 1;
            first.stages.truncate(1);
            first.observed_at = 14.into();
            journal.observe(first).unwrap();
        }
        let trade = PrivateTrade {
            trade_id: "two".into(),
            quantity: 10,
            quote_nanos: obs.stages[1].price.amount_nanos,
            execution_at: 14.into(),
        };

        if order_stream {
            journal
                .observe_private_state(PrivateOrderState {
                    session: UUID4::new(),
                    ordinal: 1,
                    stream_id: "orders".into(),
                    account: order.account().into(),
                    venue_order_id: obs.venue_order_id.clone(),
                    request_id: Some(request.to_string()),
                    instrument_uid: order.uid().into(),
                    side: order.side(),
                    status: BrokerOrderStatus::Partial,
                    order_type: 1,
                    time_in_force: 1,
                    lot_size: 10,
                    requested: 3,
                    executed: 2,
                    left: 1,
                    cancelled: 0,
                    created_at: obs.order_date,
                    completion_at: None,
                    received_at: 16.into(),
                    trades: vec![trade],
                    provisional: false,
                })
                .unwrap();
        } else {
            journal
                .observe_private(PrivateTradeBatch {
                    session: UUID4::new(),
                    ordinal: 1,
                    stream_id: "trades".into(),
                    account: order.account().into(),
                    venue_order_id: obs.venue_order_id.clone(),
                    instrument_uid: order.uid().into(),
                    side: order.side(),
                    created_at: 15.into(),
                    received_at: 16.into(),
                    trades: vec![trade],
                })
                .unwrap();
        }
        drop(journal);

        let prior = std::fs::read(&path).unwrap();
        let journal = OrderJournal::read_scoped(&path, "account", None).unwrap();
        let verify =
            |state| journal.verify_active_derivative_inventory(&HashMap::from([(request, state)]));
        assert!(journal.verify_private_recovery_inventory().is_err());
        let listed =
            ActiveLimit::decode(&row, &item, &terms, false, 18.into(), Some(&journal), None)
                .unwrap();
        assert_eq!(listed.request, order.client_order_id());
        verify(obs.clone()).unwrap();

        for field in ["venue", "trade", "price", "missing", "date"] {
            let mut wrong = obs.clone();

            match field {
                "venue" => wrong.venue_order_id = "other".into(),
                "trade" => wrong.stages[1].trade_id = "other".into(),
                "price" => wrong.stages[1].price = wrong.stages[0].price,
                "missing" => wrong.stages.clear(),
                "date" if !lost_ack || order_stream => wrong.order_date = Some(11.into()),
                "date" => wrong.order_date = None,
                _ => unreachable!(),
            }
            assert!(verify(wrong).is_err(), "{field}");
        }

        if !lost_ack {
            let mut wrong = obs;
            wrong.stages[0].trade_id = "changed".into();
            assert!(verify(wrong).is_err());
        }
        assert_eq!(journal.latest(request).is_none(), lost_ack);
        assert!(journal.verify_private_recovery_inventory().is_err());
        assert_eq!(journal.pending(), vec![request]);
        drop(journal);
        assert_eq!(std::fs::read(path).unwrap(), prior);
    }

    #[rstest::rstest]
    fn lost_derivative_acknowledgement_needs_independent_complete_evidence(
        #[values(true, false)] future: bool,
        #[values(true, false)] partial: bool,
    ) {
        use nautilus_core::UUID4;

        use crate::orders::PreparedOrder;

        let (mut item, mut terms) = crate::orders::tests::fixture();
        let mut row = state();
        let currency = if future {
            item.manifest.family = InstrumentFamily::Future;
            terms.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::new(25, 2),
            };
            row["initialSecurityPrice"]["currency"] = json!("pt.");
            "pt."
        } else {
            item.manifest.family = InstrumentFamily::Option;
            "rub"
        };
        let request = UUID4::new();
        let client = ClientOrderId::from("native");
        let order = PreparedOrder::prepare(
            "account",
            request,
            client,
            &item,
            &terms,
            OrderSide::Sell,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(125, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lost-ack");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order.clone()).unwrap();
        drop(journal);

        let prior = std::fs::read(&path).unwrap();
        let journal = OrderJournal::read_scoped(&path, "account", None).unwrap();
        let empty = HashMap::new();
        assert!(journal.verify_private_recovery_inventory().is_err());
        assert!(journal.verify_active_derivative_inventory(&empty).is_err());
        row["orderRequestId"] = json!(request.to_string());
        row.as_object_mut().unwrap().remove("timeInForce");
        if partial {
            row["lotsExecuted"] = json!("1");
            row["executionReportStatus"] = json!("EXECUTION_REPORT_STATUS_PARTIALLYFILL");
            row["stages"] = json!([{"tradeId":"one","quantity":"1","executionTime":"1970-01-01T00:00:00.000000013Z",
                "price":{"currency":currency,"units":"1","nano":260_000_000}}]);
        }
        let limit =
            ActiveLimit::decode(&row, &item, &terms, false, 16.into(), Some(&journal), None)
                .unwrap();
        assert_eq!(limit.request, client);
        let obs = BrokerOrderObservation::decode_listed_derivative(&order, row, &terms, 16.into())
            .unwrap();
        let verify = |id, observation| {
            journal.verify_active_derivative_inventory(&HashMap::from([(id, observation)]))
        };
        verify(request, obs.clone()).unwrap();
        assert!(verify(UUID4::new(), obs.clone()).is_err());
        let mut invalid = obs.clone();
        invalid.lots_requested += 1;
        assert!(verify(request, invalid).is_err());

        if partial {
            let mut sparse = obs.clone();
            sparse.stages.clear();
            assert!(verify(request, sparse).is_err());
        }
        let mut terminal = obs;
        terminal.status = crate::orders::BrokerOrderStatus::Cancelled;
        assert!(verify(request, terminal).is_err());
        assert_eq!(journal.pending(), vec![request]);
        assert!(journal.latest(request).is_none());
        assert!(journal.verify_private_inventory().is_err());
        assert!(journal.verify_private_recovery_inventory().is_err());
        drop(journal);
        assert_eq!(std::fs::read(path).unwrap(), prior);
    }

    #[rstest::rstest]
    fn active_contract_without_tif_requires_matching_durable_intent() {
        use crate::orders::PreparedOrder;
        let (mut item, terms) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Option;
        let id = nautilus_core::UUID4::new();
        let client = ClientOrderId::from("native");
        let order = PreparedOrder::prepare(
            "account",
            id,
            client,
            &item,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::new(125, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("orders");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        drop(journal);
        let journal = OrderJournal::read_scoped(&path, "account", None).unwrap();
        let mut row = state();
        row.as_object_mut().unwrap().remove("timeInForce");
        row["direction"] = json!("ORDER_DIRECTION_BUY");
        row["orderRequestId"] = json!(id.to_string());
        let decode = |row: &Value| {
            ActiveLimit::decode(row, &item, &terms, false, 16.into(), Some(&journal), None)
        };
        assert_eq!(decode(&row).unwrap().request, client);
        for (field, value) in [
            (
                "orderRequestId",
                json!(nautilus_core::UUID4::new().to_string()),
            ),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_OR_KILL")),
            ("lotsRequested", json!("1")),
            ("direction", json!("ORDER_DIRECTION_SELL")),
            (
                "initialSecurityPrice",
                json!({"currency":"rub","units":"2"}),
            ),
        ] {
            let mut changed = row.clone();
            changed[field] = value;
            assert!(decode(&changed).is_err(), "{field}");
        }
        assert!(journal.latest(id).is_none());
    }

    #[rstest::rstest]
    fn active_contract_reports_require_unambiguous_broker_evidence() {
        let (mut item, terms) = crate::orders::tests::fixture();
        item.manifest.family = InstrumentFamily::Option;
        let decode =
            |row: &Value| ActiveLimit::decode(row, &item, &terms, false, 16.into(), None, None);

        for (field, value) in [
            ("orderId", json!("")),
            ("orderRequestId", json!(" x")),
            ("timeInForce", json!("TIME_IN_FORCE_UNSPECIFIED")),
            ("timeInForce", json!("TIME_IN_FORCE_FILL_AND_KILL")),
            ("orderDate", json!("1970-01-01T00:00:00.000000017Z")),
            ("lotsExecuted", json!("1")),
            ("lotsRequested", json!("0")),
            ("lotsRequested", json!(i64::MAX)),
            ("instrumentUid", json!("other")),
            ("direction", json!("")),
            ("orderType", json!("ORDER_TYPE_MARKET")),
            (
                "initialSecurityPrice",
                json!({"currency":"usd","units":"1"}),
            ),
            (
                "executionReportStatus",
                json!("EXECUTION_REPORT_STATUS_CANCELLED"),
            ),
        ] {
            let mut changed = state();
            changed[field] = value;
            assert!(decode(&changed).is_err(), "{field}");
        }
        let mut second = state();
        second["orderId"] = json!("venue-2");
        assert!(inventory(&json!({"orders":[state(),second]})).is_err());
        second["orderRequestId"] = json!("request-2");
        assert_eq!(
            inventory(&json!({"orders":[second,state()]}))
                .unwrap()
                .len(),
            2
        );
        second["orderId"] = json!("venue-1");
        assert!(inventory(&json!({"orders":[state(),second]})).is_err());
        assert!(inventory(&json!({})).is_err());
    }
}

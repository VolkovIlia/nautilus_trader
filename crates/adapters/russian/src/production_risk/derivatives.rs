//! Operator limits shared by sandbox execution and production derivative previews.

use nautilus_core::UUID4;
use nautilus_model::{
    enums::{OrderSide, OrderType},
    events::OrderSubmitted,
    types::{AccountBalance, Currency, Money, Price, Quantity},
};
use rust_decimal::Decimal;
use serde::Serialize;

use super::{
    AccountObservation, Context, Deserialize, HashMap, InstrumentId, ProductionCashRisk,
    StrategyId, UnixNanos,
};
use crate::{
    execution::money_nanos,
    history_recovery::{CashTransferPosting, ReconciledSpotHistory},
    orders::{OrderInstruction, PreparedOrder},
    provider::{DerivativeOrderPreview, InstrumentFamily, VerifiedInstrument},
    tbank::Environment,
};

/// Explicit Moscow-day limits. The profile supplies routing, loss and long
/// position limits. Short limits apply only to futures and default to zero
/// for instruments absent from the map. All quantities are native units.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ProductionDerivativeRisk {
    pub profile: ProductionCashRisk,
    #[serde(
        serialize_with = "crate::history_recovery::serialize_sorted_map",
        deserialize_with = "super::deserialize_limits"
    )]
    pub max_short_units: HashMap<InstrumentId, i64>,
    pub max_batch_debit_rub_nanos: i128,
    pub min_free_rub_nanos: i128,
}

impl ProductionDerivativeRisk {
    pub(crate) fn short_lots(&self, item: &VerifiedInstrument) -> Option<i64> {
        self.max_short_units
            .get(&item.manifest.mapping.instrument)
            .filter(|units| **units > 0)
            .and_then(|units| units.checked_div(i64::from(item.manifest.mapping.lot_size)))
    }

    pub(crate) fn validate(
        &self,
        account: &str,
        strategy: StrategyId,
        listings: &[VerifiedInstrument],
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        self.profile.check_day(now)?;
        self.validate_scope(account, strategy, listings)
    }

    pub(crate) fn validate_scope(
        &self,
        account: &str,
        strategy: StrategyId,
        listings: &[VerifiedInstrument],
    ) -> anyhow::Result<()> {
        let profile = &self.profile;
        anyhow::ensure!(
            profile.valid_scope(account)
                && strategy == profile.strategy_id
                && self.max_batch_debit_rub_nanos > 0
                && self.min_free_rub_nanos >= 0
                && self
                    .max_short_units
                    .keys()
                    .all(|id| profile.limits.contains_key(id)),
            "invalid derivative profile or routing"
        );

        for id in profile.limits.keys() {
            let item = listings
                .iter()
                .find(|row| row.manifest.mapping.instrument == *id)
                .context("derivative profile outside inventory")?;
            self.check_contract_limits(
                *id,
                item.manifest.family,
                i64::from(item.manifest.mapping.lot_size),
            )?;
        }
        Ok(())
    }

    fn check_contract_limits(
        &self,
        id: InstrumentId,
        family: InstrumentFamily,
        lot: i64,
    ) -> anyhow::Result<()> {
        let limits = self
            .profile
            .limits
            .get(&id)
            .context("missing contract limits")?;
        let short = self.max_short_units.get(&id).copied().unwrap_or_default();
        anyhow::ensure!(
            matches!(family, InstrumentFamily::Future | InstrumentFamily::Option)
                && lot > 0
                && limits.max_order_units > 0
                && limits.max_position_units > 0
                && limits.max_order_units % lot == 0
                && limits.max_position_units % lot == 0
                && short >= 0
                && short % lot == 0
                && (short == 0 || family == InstrumentFamily::Future),
            "invalid derivative position limits"
        );
        Ok(())
    }

    fn check_holding(&self, id: InstrumentId, quantity: i64) -> anyhow::Result<()> {
        let limits = self
            .profile
            .limits
            .get(&id)
            .context("contract outside derivative profile")?;
        let short = self.max_short_units.get(&id).copied().unwrap_or(0);
        anyhow::ensure!(
            quantity <= limits.max_position_units
                && quantity >= short.checked_neg().context("short limit overflow")?,
            "derivative order or position exceeds profile"
        );
        Ok(())
    }

    pub(crate) fn check_position(
        &self,
        id: InstrumentId,
        max_order_units: u64,
        projected: i64,
    ) -> anyhow::Result<()> {
        let limits = self
            .profile
            .limits
            .get(&id)
            .context("contract outside derivative profile")?;
        anyhow::ensure!(
            max_order_units > 0 && max_order_units <= u64::try_from(limits.max_order_units)?,
            "derivative order or position exceeds profile"
        );
        self.check_holding(id, projected)
    }

    pub(crate) fn check_batch(&self, previews: &[DerivativeOrderPreview]) -> anyhow::Result<i128> {
        let first = previews.first().context("empty derivative risk batch")?;
        let mut previous_free = None;
        let mut previous_at = first.observed_at;
        let mut debit = 0_i128;
        let mut fees = 0_i128;

        for row in previews {
            let buy = row.side == OrderSide::Buy;
            anyhow::ensure!(
                row.account_id == first.account_id
                    && row.observed_at >= previous_at
                    && row.lots > 0
                    && row.lots <= row.max_lots
                    && (row.projected_units > row.position_units) == buy
                    && row.required_cash.currency == Currency::RUB()
                    && row.commission.currency == Currency::RUB()
                    && row.remaining_cash.currency == Currency::RUB(),
                "inconsistent derivative quote batch"
            );
            self.check_position(
                row.instrument_id,
                row.projected_units.abs_diff(row.position_units),
                row.projected_units,
            )?;
            let cost = money_nanos(row.required_cash)?;
            let remaining = money_nanos(row.remaining_cash)?;
            // Each quote consumes the preceding free balance. Reductions cannot fund a peer.
            if let Some(prior) = previous_free {
                anyhow::ensure!(
                    remaining.checked_add(cost) == Some(prior),
                    "derivative free cash changed within batch"
                );
            }
            previous_free = Some(remaining);
            previous_at = row.observed_at;
            let fee = money_nanos(row.commission)?;
            debit = debit
                .checked_add(cost)
                .context("derivative debit overflow")?;
            fees = fees.checked_add(fee).context("derivative fee overflow")?;
            anyhow::ensure!(
                fee >= 0
                    && cost >= fee
                    && debit <= self.max_batch_debit_rub_nanos
                    && remaining >= self.min_free_rub_nanos,
                "derivative debit or free cash limit exceeded"
            );
        }
        Ok(fees)
    }

    fn opening_equity(&self, opening: &ReconciledSpotHistory) -> anyhow::Result<i128> {
        anyhow::ensure!(
            opening.account == self.profile.broker_account
                && opening.positions.is_empty()
                && opening.contract_postings.is_some(),
            "expected flat production contract opening"
        );
        let transfers = opening
            .transfers
            .as_deref()
            .context("missing contract transfers")?;

        if opening.executions.is_empty() {
            opening.verify_transfer_opening()?;
        } else {
            anyhow::ensure!(
                opening.executions.iter().all(|row| row.opening.is_some()),
                "incomplete derivative opening terms"
            );
            opening.verify_contract_payments()?;
        }
        let mut equity = opening.cash_nanos;

        for transfer in transfers {
            if transfer.at.as_u64() / 1_000_000_000 >= self.profile.day_start_secs {
                equity = equity
                    .checked_sub(transfer.amount_nanos)
                    .context("derivative equity overflow")?;
            }
        }
        Ok(equity)
    }

    // Repricing yields individual debits, while admission persists cumulative
    // account costs and the projected quantity on the current listing only.
    pub(crate) fn opening_funding(
        &self,
        opening: &ReconciledSpotHistory,
        listings: &[VerifiedInstrument],
        orders: &[PreparedOrder],
        quotes: &[DerivativeOrderPreview],
        equity: i128,
        free: Money,
    ) -> anyhow::Result<DerivativeFunding> {
        self.opening_reserves(opening, listings, orders, quotes, equity, free)?
            .pop()
            .context("missing priced contract")
    }

    // Keep every prefix decision. A working DAY purchase can be admitted
    // only against the reserve already verified for its predecessors.
    pub(crate) fn opening_reserves(
        &self,
        opening: &ReconciledSpotHistory,
        listings: &[VerifiedInstrument],
        orders: &[PreparedOrder],
        quotes: &[DerivativeOrderPreview],
        equity: i128,
        free: Money,
    ) -> anyhow::Result<Vec<DerivativeFunding>> {
        anyhow::ensure!(
            orders.len() == quotes.len()
                && self.profile.broker_account == opening.account
                && free.currency == Currency::RUB()
                && (!opening.positions.is_empty()
                    || equity == self.opening_equity(opening)?
                        && money_nanos(free)? == opening.cash_nanos),
            "incomplete derivative quotes or conflicting opening equity"
        );
        let fees_nanos = self.check_batch(quotes)?;
        let account = Environment::Production.account_id(&opening.account)?;
        let mut decisions = Vec::with_capacity(orders.len());
        let mut accrued = 0_i128;
        let mut positions = HashMap::new();
        let mut debit = Decimal::ZERO;
        let cash = free.as_decimal();

        for (order, quote) in orders.iter().zip(quotes) {
            let id = order.instrument();
            let item = listings
                .iter()
                .find(|row| row.manifest.mapping.instrument == id)
                .context("missing priced contract")?;
            let units = order.native_units(order.lots())?;
            let held = opening.positions.get(&id).copied().unwrap_or_default();
            anyhow::ensure!(
                held >= Decimal::ZERO && held.fract().is_zero(),
                "invalid opening purchase quantity"
            );
            let held = i64::try_from(held)?;
            let (prior, capacity, original) = positions.entry(id).or_insert((held, i64::MAX, held));
            *capacity = (*capacity).min(quote.max_lots);
            let projected = prior
                .checked_add(units)
                .context("contract quantity overflow")?;
            let charge = quote.required_cash.as_decimal();
            let fee = quote.commission.as_decimal();
            debit = debit
                .checked_add(charge)
                .context("opening debit overflow")?;
            anyhow::ensure!(
                order.account() == opening.account
                    && order.matches_listing(item)
                    && order.terms_id() == item.terms_id
                    && order.side() == OrderSide::Buy
                    && quote.account_id == account
                    && quote.instrument_id == id
                    && quote.side == order.side()
                    && quote.lots == order.lots()
                    && quote.position_units == *prior
                    && quote.projected_units == projected
                    && units > 0
                    && (projected - *original)
                        .checked_div(order.native_units(1)?)
                        .is_some_and(|lots| lots <= *capacity)
                    && quote.required_cash.currency == Currency::RUB()
                    && quote.commission.currency == Currency::RUB()
                    && quote.remaining_cash.currency == Currency::RUB()
                    && charge > fee
                    && cash.checked_sub(debit) == Some(quote.remaining_cash.as_decimal()),
                "contract quote differs from purchase or opening funds"
            );

            match order.family() {
                Some(InstrumentFamily::Future) => {}
                Some(InstrumentFamily::Option) => verify_option_charge(
                    order.native_price(),
                    units,
                    item.manifest
                        .expected_underlying_units
                        .context("missing option multiplier")?,
                    charge,
                    fee,
                )?,
                _ => anyhow::bail!("expected a futures or option purchase"),
            }
            *prior = projected;
            accrued = accrued
                .checked_add(money_nanos(quote.commission)?)
                .context("contract fees overflow")?;
            decisions.push(DerivativeFunding {
                held: *original,
                projected,
                debit,
                queue_debit: Decimal::ZERO,
                remaining: quote.remaining_cash.as_decimal(),
                adjusted_equity_nanos: equity,
                fees_nanos: accrued,
            });
        }
        anyhow::ensure!(accrued == fees_nanos, "inconsistent contract fees");
        Ok(decisions)
    }

    // Verify the exact incremental cost of each independent DAY order.
    // Quantities accumulate by instrument, but all orders share one wallet.
    pub(crate) fn verify_day_reserves(
        &self,
        opening: &ReconciledSpotHistory,
        listings: &[VerifiedInstrument],
        orders: &[PreparedOrder],
        quotes: &[DerivativeOrderPreview],
        reserves: &[DerivativeFunding],
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        let equity = self.opening_equity(opening)?;
        let account = Environment::Production.account_id(&opening.account)?;
        let first = orders
            .first()
            .and_then(PreparedOrder::direct_submission)
            .context("missing initial DAY submission")?;
        anyhow::ensure!(
            orders.len() == quotes.len() && orders.len() == reserves.len(),
            "incomplete DAY funding sequence"
        );
        let mut previous = None;
        let mut units = HashMap::new();
        let mut requests = std::collections::HashSet::new();
        let mut clients = std::collections::HashSet::new();
        let mut initializations = std::collections::HashSet::new();

        for ((order, quote), reserve) in orders.iter().zip(quotes).zip(reserves) {
            let id = order.instrument();
            let item = listings
                .iter()
                .find(|row| row.manifest.mapping.instrument == id)
                .context("missing DAY contract")?;
            let event = order
                .direct_submission()
                .context("missing DAY submission")?;
            let held = units.entry(id).or_insert(0_i64);
            let projected = held
                .checked_add(order.native_units(order.lots())?)
                .context("working DAY quantity overflow")?;
            anyhow::ensure!(
                requests.insert(order.request_id())
                    && clients.insert(order.client_order_id())
                    && event
                        .causation_id
                        .is_some_and(|init| initializations.insert(init))
                    && order.matches_listing(item)
                    && order.instruction() == OrderInstruction::LimitDay
                    && order.side() == OrderSide::Buy
                    && order.reduction.is_none()
                    && event.trader_id == first.trader_id
                    && event.account_id == account
                    && quote.account_id == account
                    && quote.instrument_id == id
                    && quote.side == order.side()
                    && quote.lots == order.lots()
                    && quote.observed_at <= order.prepared_at()
                    && quote.position_units == *held
                    && quote.projected_units == projected
                    && quote.remaining_cash.as_decimal() == reserve.remaining,
                "DAY reserve differs from the native order or quote"
            );
            *held = projected;
            let proof = DerivativeAdmission::new(self, order, reserve.clone(), at)?;
            if let Some(peer) = &previous {
                proof.verify_day_peer(peer, id)?;
            }
            proof.verify_working_exposure(order, projected, order.prepared_at(), None)?;
            proof.verify_opening_funds(
                order,
                opening,
                equity,
                previous.as_ref(),
                item.manifest.expected_underlying_units,
            )?;
            proof.verify_working_charge(
                money_nanos(quote.required_cash)?,
                money_nanos(quote.commission)?,
                previous.as_ref(),
            )?;
            previous = Some(proof);
        }
        Ok(())
    }

    // Orders in a batch can execute independently. Never use a planned
    // reduction to justify an increase while any contract breaches its cap.
    pub(crate) fn check_portfolio(
        &self,
        listings: &[VerifiedInstrument],
        snapshots: &[&AccountObservation],
        projections: impl IntoIterator<Item = (InstrumentId, i64, i64)>,
        transfers: Option<&[CashTransferPosting]>,
        fees: i128,
        now: UnixNanos,
    ) -> anyhow::Result<i128> {
        let equity = self.check_observations(snapshots, transfers, fees, now)?;
        let inventory: HashMap<_, _> = listings
            .iter()
            .map(|item| (item.manifest.mapping.instrument, item))
            .collect();
        anyhow::ensure!(
            inventory.len() == listings.len(),
            "duplicate derivative inventory"
        );
        let mut positions = HashMap::new();
        let mut reducing = true;

        for (id, held, projected) in projections {
            let item = inventory.get(&id).context("projection outside inventory")?;
            let lot = i64::from(item.manifest.mapping.lot_size);
            anyhow::ensure!(
                matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ) && lot > 0
                    && projected % lot == 0
                    && positions.insert(id, held).is_none()
                    && held != projected
                    && (held == 0 || projected == 0 || held.signum() == projected.signum()),
                "invalid derivative portfolio projection"
            );
            self.check_holding(id, projected)?;
            reducing &= projected.unsigned_abs() < held.unsigned_abs();
        }
        anyhow::ensure!(
            !positions.is_empty() && !snapshots.is_empty(),
            "missing derivative portfolio evidence"
        );

        for snapshot in snapshots {
            anyhow::ensure!(
                snapshot.account == self.profile.broker_account,
                "derivative portfolio account mismatch"
            );
            let mut observed = HashMap::new();

            for row in &snapshot.holdings {
                let item = inventory
                    .get(&row.instrument)
                    .context("unmapped portfolio holding")?;
                let mapping = &item.manifest.mapping;
                anyhow::ensure!(
                    row.uid == mapping.uid
                        && row.position_uid == item.manifest.position_uid
                        && row.terms_id == item.terms_id
                        && observed.insert(row.instrument, row.quantity).is_none(),
                    "derivative portfolio holding identity mismatch"
                );

                if !matches!(
                    item.manifest.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ) {
                    continue;
                }
                let lot = i64::from(mapping.lot_size);
                anyhow::ensure!(
                    lot > 0
                        && row.quantity % lot == 0
                        && row.blocked >= 0
                        && row.unblocked.checked_add(row.blocked) == Some(row.quantity),
                    "invalid derivative portfolio quantity"
                );

                if !reducing && row.quantity != 0 {
                    self.check_holding(row.instrument, row.quantity)?;
                }
            }

            for (id, held) in &positions {
                anyhow::ensure!(
                    observed.get(id).copied().unwrap_or(0) == *held,
                    "derivative projection differs from account holdings"
                );
            }
        }
        Ok(equity)
    }

    fn check_observations(
        &self,
        snapshots: &[&AccountObservation],
        transfers: Option<&[CashTransferPosting]>,
        fees: i128,
        now: UnixNanos,
    ) -> anyhow::Result<i128> {
        self.profile.check_day(now)?;
        anyhow::ensure!(
            !snapshots.is_empty() && fees >= 0,
            "missing derivative equity or negative fees"
        );
        let mut minimum = i128::MAX;

        for snapshot in snapshots {
            self.profile
                .check_day(snapshot.positions_window.started_at)?;
            self.profile
                .check_day(snapshot.portfolio_window.started_at)?;
            let adjusted = self.profile.performance_snapshot(snapshot, transfers)?;
            self.profile.check_equity(&adjusted, fees)?;
            minimum = minimum.min(
                adjusted
                    .reported_portfolio_value
                    .as_ref()
                    .context("missing derivative equity")?
                    .amount_nanos,
            );
        }
        Ok(minimum)
    }
}

pub(crate) fn verify_option_charge(
    price: Option<Decimal>,
    units: i64,
    multiplier: Decimal,
    debit: Decimal,
    fee: Decimal,
) -> anyhow::Result<()> {
    let premium = price
        .and_then(|price| price.checked_mul(Decimal::from(units)))
        .and_then(|value| value.checked_mul(multiplier))
        .context("option premium overflow")?;
    anyhow::ensure!(
        multiplier > Decimal::ZERO
            && premium > Decimal::ZERO
            && premium.checked_add(fee) == Some(debit),
        "production option debit differs from premium and fee"
    );
    Ok(())
}

// Keep the aggregate projection (including working orders and list tails)
// distinct from the cumulative queue debit. A DAY order can occur in both.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DerivativeFunding {
    pub held: i64,
    pub projected: i64,
    pub debit: Decimal,
    pub queue_debit: Decimal,
    pub remaining: Decimal,
    pub adjusted_equity_nanos: i128,
    pub fees_nanos: i128,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TriggerDecision {
    original_id: UUID4,
    original_type: OrderType,
    original_trigger_price: Option<Price>,
    limit_id: UUID4,
    release_id: UUID4,
    released_price: Price,
    released_at: UnixNanos,
}

impl TriggerDecision {
    fn capture(order: &PreparedOrder) -> Option<Self> {
        let trigger = order.derivative_release.as_deref()?;
        Some(Self {
            original_id: trigger.original.event_id,
            original_type: trigger.original.order_type,
            original_trigger_price: trigger.original.trigger_price,
            limit_id: trigger.limit.event_id,
            release_id: trigger.release.event_id,
            released_price: trigger.release.released_price,
            released_at: trigger.release.ts_event,
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DerivativeAdmission {
    pub(crate) request: UUID4,
    submission: UUID4,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    trigger: Option<Box<TriggerDecision>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replacement_target: Option<UUID4>,
    instruction: OrderInstruction,
    units: i64,
    price: Option<Decimal>,
    checked_at: UnixNanos,
    risk: ProductionDerivativeRisk,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reduction: Option<Box<ReductionQuote>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reopening: Option<Box<ContractReopening>>,
    // The first admission pins the full group before any broker mutation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) day_group: Option<Box<DayGroup>>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) protective_exit: bool,
    funding: DerivativeFunding,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct DayGroup {
    pub(crate) risk: ProductionDerivativeRisk,
    pub(crate) max_orders: u32,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub(crate) reductions: bool,
}

impl DayGroup {
    pub(crate) fn check_limit(limit: u32) -> anyhow::Result<()> {
        anyhow::ensure!(
            (2..=crate::automatic_recovery::MAX_PENDING_ORDERS).contains(&(limit as usize)),
            "invalid DAY purchase count"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ContractReopening {
    prior: Vec<UUID4>,
    history: ReconciledSpotHistory,
}

// Closing costs are individual commissions. Never treat premium proceeds
// or margin release as buying power before execution.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReductionQuote {
    observed_at: UnixNanos,
    cash_nanos: i128,
    locked_nanos: i128,
    fee_nanos: i128,
    equity_nanos: i128,
    multiplier: Option<Decimal>,
}

impl DerivativeAdmission {
    pub(crate) fn new(
        profile: &ProductionDerivativeRisk,
        order: &PreparedOrder,
        funding: DerivativeFunding,
        checked_at: UnixNanos,
    ) -> anyhow::Result<Self> {
        Self::capture(profile, order, funding, checked_at, None)
    }

    // Re-evaluate the exact funded order after rate limiting. Changes to
    // unrelated instruments in a large profile do not affect this order.
    pub(crate) fn recheck_contract(
        self,
        profile: &ProductionDerivativeRisk,
        order: &PreparedOrder,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        self.verify(order, None)?;
        anyhow::ensure!(at >= self.checked_at, "contract admission clock regressed");
        let mut current = Self::new(profile, order, self.funding, at)?;
        anyhow::ensure!(self.risk == current.risk, "contract risk profile changed");
        anyhow::ensure!(
            self.reduction.is_some() == order.reduction.is_some(),
            "contract reduction evidence mismatch"
        );

        if let Some(quote) = self.reduction {
            let multiplier = quote.multiplier;
            current.reduction = Some(quote);
            current.verify_production_reduction(order, current.funding.held, multiplier)?;
        }
        current.reopening = self.reopening;
        Ok(current)
    }

    pub(crate) fn for_replacement(
        profile: &ProductionDerivativeRisk,
        order: &PreparedOrder,
        funding: DerivativeFunding,
        checked_at: UnixNanos,
        target: UUID4,
        initial: &PreparedOrder,
    ) -> anyhow::Result<Self> {
        Self::capture(profile, order, funding, checked_at, Some((target, initial)))
    }

    fn capture(
        profile: &ProductionDerivativeRisk,
        order: &PreparedOrder,
        funding: DerivativeFunding,
        checked_at: UnixNanos,
        replacement: Option<(UUID4, &PreparedOrder)>,
    ) -> anyhow::Result<Self> {
        // Persist only the applicable limits, even for a large configured universe.
        let id = order.instrument();
        let base = &profile.profile;
        let limits = base.limits.get(&id).context("missing derivative profile")?;
        let risk = ProductionDerivativeRisk {
            profile: ProductionCashRisk {
                broker_account: base.broker_account.clone(),
                strategy_id: base.strategy_id,
                day_start_secs: base.day_start_secs,
                opening_equity_rub_nanos: base.opening_equity_rub_nanos,
                max_daily_loss_rub_nanos: base.max_daily_loss_rub_nanos,
                limits: HashMap::from([(id, limits.clone())]),
            },
            max_short_units: profile
                .max_short_units
                .get(&id)
                .map(|&units| (id, units))
                .into_iter()
                .collect(),
            max_batch_debit_rub_nanos: profile.max_batch_debit_rub_nanos,
            min_free_rub_nanos: profile.min_free_rub_nanos,
        };
        let admission = Self {
            request: order.request_id(),
            submission: Self::event(replacement.map_or(order, |(_, initial)| initial))?.event_id,
            trigger: TriggerDecision::capture(order).map(Box::new),
            replacement_target: replacement.map(|(target, _)| target),
            instruction: order.instruction(),
            units: order.native_units(order.lots())?,
            price: order.native_price(),
            checked_at,
            risk,
            reduction: None,
            reopening: None,
            day_group: None,
            protective_exit: false,
            funding,
        };
        admission.verify(order, replacement)?;
        Ok(admission)
    }

    fn event(order: &PreparedOrder) -> anyhow::Result<OrderSubmitted> {
        order
            .direct_submission()
            .or_else(|| order.release_submission())
            .or_else(|| order.list_submission().map(|(_, event)| event))
            .context("missing derivative submission event")
    }

    // A subsequent order must preserve the original risk policy and clock order.
    pub(crate) fn continues_profile(&self, previous: &Self, observed_at: UnixNanos) -> bool {
        self.risk == previous.risk
            && self.checked_at >= previous.checked_at
            && self.checked_at >= observed_at
    }

    pub(crate) fn verify_cancellation(
        &self,
        order: &PreparedOrder,
        risk: &ProductionDerivativeRisk,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        risk.profile.check_day(at)?;
        anyhow::ensure!(
            self.instruction == OrderInstruction::LimitDay,
            "expected original DAY admission"
        );
        self.verify_profile(order, risk)
    }

    pub(crate) fn verify_profile(
        &self,
        order: &PreparedOrder,
        risk: &ProductionDerivativeRisk,
    ) -> anyhow::Result<()> {
        let projected = Self::new(risk, order, self.funding.clone(), self.checked_at)?;
        anyhow::ensure!(
            order.contract_submission().is_some()
                && self.request == order.request_id()
                && self.submission == projected.submission
                && self.risk == projected.risk,
            "contract profile differs from original admission"
        );
        Ok(())
    }

    pub(crate) fn verify_working_owner(&self, initial: &PreparedOrder) -> anyhow::Result<()> {
        anyhow::ensure!(
            Self::event(initial)?.strategy_id == self.risk.profile.strategy_id,
            "working derivative belongs to another strategy"
        );
        Ok(())
    }

    pub(crate) fn verify_working_exposure(
        &self,
        order: &PreparedOrder,
        mut units: i64,
        observed_at: UnixNanos,
        tail: Option<&[Quantity]>,
    ) -> anyhow::Result<()> {
        let projected = self.funding.projected.abs_diff(self.funding.held);

        let legacy_list = tail.is_none()
            && order.list_submission().is_some()
            && self.replacement_target.is_none();

        if let Some(quantities) = tail {
            let lot = order.native_units(1)?;

            for quantity in quantities {
                let value = quantity.as_decimal();
                anyhow::ensure!(value.is_integer(), "fractional derivative list quantity");
                let member = i64::try_from(value)?;
                anyhow::ensure!(
                    member > 0 && member % lot == 0,
                    "invalid derivative list lot"
                );
                self.risk.check_position(
                    order.instrument(),
                    u64::try_from(member)?,
                    self.funding.projected,
                )?;
                units = units
                    .checked_add(member)
                    .context("derivative list exposure overflow")?;
            }
        } else if legacy_list {
            // Older journals without admission receipts only identify the tail.
            let minimum = order.native_units(i64::try_from(order.list_tail.len())?)?;
            units = units
                .checked_add(minimum)
                .context("derivative list exposure overflow")?;
        }
        let working = u64::try_from(units)?;
        anyhow::ensure!(
            self.checked_at >= observed_at
                && (projected == working || (legacy_list && projected > working)),
            "derivative admission differs from working exposure"
        );
        Ok(())
    }

    fn cumulative_debit(&self) -> Decimal {
        self.funding.debit
    }

    pub(crate) fn bind_reopening(
        &mut self,
        prior: Vec<UUID4>,
        history: ReconciledSpotHistory,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.reopening.is_none()
                && self.reduction.is_none()
                && !prior.is_empty()
                && history.positions.is_empty(),
            "expected one flat contract reopening"
        );
        self.reopening = Some(Box::new(ContractReopening { prior, history }));
        Ok(())
    }

    pub(crate) fn reopening(&self) -> Option<(&[UUID4], &ReconciledSpotHistory)> {
        self.reopening
            .as_ref()
            .map(|value| (value.prior.as_slice(), &value.history))
    }

    pub(crate) fn verify_day_peer(
        &self,
        peer: &Self,
        instrument: InstrumentId,
    ) -> anyhow::Result<()> {
        let a = &self.risk.profile;
        let b = &peer.risk.profile;
        anyhow::ensure!(
            self.reopening.is_none()
                && peer.reopening.is_none()
                && self.instruction == OrderInstruction::LimitDay
                && peer.instruction == OrderInstruction::LimitDay
                && self.checked_at >= peer.checked_at
                && a.strategy_id == b.strategy_id
                && a.broker_account == b.broker_account
                && a.day_start_secs == b.day_start_secs
                && a.opening_equity_rub_nanos == b.opening_equity_rub_nanos
                && a.max_daily_loss_rub_nanos == b.max_daily_loss_rub_nanos
                && self.risk.max_batch_debit_rub_nanos == peer.risk.max_batch_debit_rub_nanos
                && self.risk.min_free_rub_nanos == peer.risk.min_free_rub_nanos
                && (!b.limits.contains_key(&instrument) || self.risk == peer.risk),
            "inconsistent production DAY funding policy"
        );
        Ok(())
    }

    // DAY funding covers every working purchase. The difference between
    // consecutive decisions is the new order's individual reserve.
    fn incremental_charge(&self, previous: Option<&Self>) -> anyhow::Result<(Decimal, i128)> {
        // A confirmed flat opening has its own wallet. A previous sale
        // or unfilled DAY order contributes no reserve to this cycle.
        let previous = if let Some(reopening) = &self.reopening {
            anyhow::ensure!(
                previous.is_none_or(|peer| reopening.prior.last() == Some(&peer.request)),
                "unexpected predecessor for contract reopening"
            );
            None
        } else {
            previous
        };
        let debit = self
            .funding
            .debit
            .checked_sub(previous.map_or(Decimal::ZERO, Self::cumulative_debit))
            .context("contract debit overflow")?;
        let fee = self
            .funding
            .fees_nanos
            .checked_sub(previous.map_or(0, |p| p.funding.fees_nanos))
            .context("contract fee overflow")?;
        anyhow::ensure!(
            fee >= 0 && debit > Decimal::try_from_i128_with_scale(fee, 9)?,
            "missing incremental contract reserve"
        );
        Ok((debit, fee))
    }

    pub(crate) fn production_reduction(
        profile: &ProductionDerivativeRisk,
        order: &PreparedOrder,
        quote: &DerivativeOrderPreview,
        history: &ReconciledSpotHistory,
        balance: AccountBalance,
        equity: i128,
        multiplier: Option<Decimal>,
    ) -> anyhow::Result<Self> {
        let event = order
            .contract_submission()
            .context("missing native sale event")?;
        let fee = profile.check_batch(std::slice::from_ref(quote))?;
        let held = history
            .positions
            .get(&order.instrument())
            .context("missing sale holding")?;
        anyhow::ensure!(
            history.account == order.account()
                && event.account_id == Environment::Production.account_id(&history.account)?
                && history.as_of <= order.prepared_at()
                && *held == Decimal::from(quote.position_units)
                && quote.account_id == event.account_id
                && quote.instrument_id == order.instrument()
                && quote.exchange_limit_orders
                && quote.side == order.side()
                && quote.lots == order.lots()
                && quote.lots <= quote.max_lots
                && balance.total.currency == Currency::RUB()
                && balance.locked.currency == Currency::RUB()
                && balance.free.currency == Currency::RUB()
                && money_nanos(balance.total)? == history.cash_nanos
                && balance
                    .free
                    .as_decimal()
                    .checked_add(balance.locked.as_decimal())
                    == Some(balance.total.as_decimal())
                && quote.remaining_cash.currency == Currency::RUB()
                && quote.commission.currency == Currency::RUB()
                && quote.required_cash.currency == Currency::RUB(),
            "invalid contract reduction quote"
        );
        let funding = DerivativeFunding {
            held: quote.position_units,
            projected: quote.projected_units,
            debit: quote.required_cash.as_decimal(),
            queue_debit: Decimal::ZERO,
            remaining: quote.remaining_cash.as_decimal(),
            adjusted_equity_nanos: equity,
            fees_nanos: fee,
        };
        let mut admission = Self::new(profile, order, funding, event.ts_event)?;
        admission.reduction = Some(Box::new(ReductionQuote {
            observed_at: quote.observed_at,
            cash_nanos: history.cash_nanos,
            locked_nanos: money_nanos(balance.locked)?,
            fee_nanos: fee,
            equity_nanos: equity,
            multiplier,
        }));
        admission.verify_production_reduction(order, quote.position_units, multiplier)?;
        Ok(admission)
    }

    // Each admission retains only its own contract's limits. Compare those
    // limits with the filled entry even during an offline journal replay.
    pub(crate) fn verify_reduction_source(&self, purchase: &Self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.reduction.is_some()
                && purchase.reduction.is_none()
                && (!purchase.protective_exit || self.trigger.is_some())
                && self.checked_at >= purchase.checked_at
                && self.risk == purchase.risk,
            "contract sale differs from original purchase policy"
        );
        Ok(())
    }

    pub(crate) fn verify_production_reduction(
        &self,
        order: &PreparedOrder,
        held: i64,
        multiplier: Option<Decimal>,
    ) -> anyhow::Result<()> {
        let evidence = self.reduction.as_ref().context("missing reduction quote")?;
        let free = evidence
            .cash_nanos
            .checked_sub(evidence.locked_nanos)
            .context("contract collateral overflow")?;
        let funding = &self.funding;
        order.dispatch_time_left(self.checked_at, 120_000_000_000, None)?;
        anyhow::ensure!(
            order.is_derivative_ioc()
                && order.side() == OrderSide::Sell
                && order.reduction
                    == Some((
                        self.risk.profile.strategy_id,
                        nautilus_common::cache::netting_position_id(
                            order.instrument(),
                            self.risk.profile.strategy_id
                        ),
                    ))
                && order
                    .contract_submission()
                    .is_some_and(|event| event.causation_id.is_some())
                && order.short_strategy.is_none()
                && evidence.locked_nanos >= 0
                && evidence.observed_at <= order.prepared_at()
                && evidence.multiplier == multiplier
                && multiplier.is_some() == (order.family() == Some(InstrumentFamily::Option))
                && held > 0
                && funding.held == held
                && held.checked_sub(self.units) == Some(funding.projected)
                && funding.projected >= 0
                && funding.queue_debit.is_zero()
                && funding.fees_nanos == evidence.fee_nanos
                && funding.adjusted_equity_nanos == evidence.equity_nanos
                && funding.debit == Decimal::try_from_i128_with_scale(evidence.fee_nanos, 9)?
                && funding.debit.checked_add(funding.remaining)
                    == Some(Decimal::try_from_i128_with_scale(free, 9)?),
            "production sale differs from held quantity or commission reserve"
        );
        Ok(())
    }

    pub(crate) fn verify_option_execution(
        &self,
        order: &PreparedOrder,
        multiplier: Decimal,
        previous: Option<&Self>,
    ) -> anyhow::Result<()> {
        if order.side() == OrderSide::Buy {
            return self.verify_option_debit(multiplier, previous);
        }
        self.verify_production_reduction(order, self.funding.held, Some(multiplier))
    }

    pub(crate) fn verify_production_opening(
        &self,
        order: &PreparedOrder,
        opening: &ReconciledSpotHistory,
        previous: Option<&Self>,
        option_multiplier: Option<Decimal>,
    ) -> anyhow::Result<()> {
        let equity = self.risk.opening_equity(opening)?;
        self.verify_opening_funds(order, opening, equity, previous, option_multiplier)
    }

    fn verify_opening_funds(
        &self,
        order: &PreparedOrder,
        opening: &ReconciledSpotHistory,
        equity: i128,
        previous: Option<&Self>,
        option_multiplier: Option<Decimal>,
    ) -> anyhow::Result<()> {
        let funding = &self.funding;
        self.incremental_charge(previous)?;

        if order.family() == Some(InstrumentFamily::Option) {
            self.verify_option_debit(
                option_multiplier.context("missing option multiplier")?,
                previous,
            )?;
        }
        order.dispatch_time_left(self.checked_at, 120_000_000_000, None)?;
        anyhow::ensure!(
            self.reduction.is_none()
                && opening.as_of <= order.prepared_at()
                && order.contract_submission().is_some()
                && funding.held == 0
                && funding.projected >= self.units
                && funding.queue_debit.is_zero()
                && funding.debit.normalize().scale() <= 9
                && funding.remaining.normalize().scale() <= 9
                && funding.adjusted_equity_nanos == equity
                && funding.debit.checked_add(funding.remaining)
                    == Some(Decimal::try_from_i128_with_scale(opening.cash_nanos, 9)?)
                && funding.debit > Decimal::try_from_i128_with_scale(funding.fees_nanos, 9)?,
            "production derivative funding differs from the verified opening"
        );
        Ok(())
    }

    pub(crate) fn extend_day_reserve(
        &self,
        risk: &ProductionDerivativeRisk,
        quote: &DerivativeOrderPreview,
        balance: AccountBalance,
    ) -> anyhow::Result<DerivativeFunding> {
        self.verify_day_wallet(balance, Decimal::ZERO)?;
        let fees_nanos = self
            .funding
            .fees_nanos
            .checked_add(risk.check_batch(std::slice::from_ref(quote))?)
            .context("working DAY fees overflow")?;
        let charge = quote.required_cash.as_decimal();
        let debit = self
            .funding
            .debit
            .checked_add(charge)
            .context("working DAY debit overflow")?;
        let remaining = balance
            .free
            .as_decimal()
            .checked_sub(charge)
            .context("working DAY cash overflow")?;
        anyhow::ensure!(
            self.instruction == OrderInstruction::LimitDay
                && self.reopening.is_none()
                && self.reduction.is_none()
                && quote.side == OrderSide::Buy
                && quote.position_units >= 0
                && quote.projected_units > quote.position_units
                && quote.required_cash.currency == Currency::RUB()
                && quote.commission.currency == Currency::RUB()
                && quote.remaining_cash.currency == Currency::RUB()
                && charge > quote.commission.as_decimal()
                && remaining == quote.remaining_cash.as_decimal()
                && debit <= Decimal::try_from_i128_with_scale(risk.max_batch_debit_rub_nanos, 9)?,
            "working DAY quote exceeds the remaining budget"
        );
        Ok(DerivativeFunding {
            held: 0,
            projected: quote.projected_units,
            debit,
            queue_debit: Decimal::ZERO,
            remaining,
            adjusted_equity_nanos: self.funding.adjusted_equity_nanos,
            fees_nanos,
        })
    }

    pub(crate) fn day_reserve(&self, previous: Option<&Self>) -> anyhow::Result<Decimal> {
        anyhow::ensure!(
            self.instruction == OrderInstruction::LimitDay
                && self.reduction.is_none()
                && self.funding.held == 0,
            "expected opening DAY purchase"
        );
        Ok(self.incremental_charge(previous)?.0)
    }

    pub(crate) fn verify_day_wallet(
        &self,
        balance: AccountBalance,
        released: Decimal,
    ) -> anyhow::Result<()> {
        let funds = &self.funding;
        anyhow::ensure!(
            !released.is_sign_negative()
                && released <= funds.debit
                && balance.total.currency == Currency::RUB()
                && balance.locked.currency == Currency::RUB()
                && balance.free.currency == Currency::RUB()
                && Some(balance.locked.as_decimal()) == funds.debit.checked_sub(released)
                && Some(balance.free.as_decimal()) == funds.remaining.checked_add(released)
                && Some(balance.total.as_decimal()) == funds.debit.checked_add(funds.remaining),
            "working DAY wallet differs from admitted reserves"
        );
        Ok(())
    }

    pub(crate) fn verify_working_charge(
        &self,
        total: i128,
        fee: i128,
        previous: Option<&Self>,
    ) -> anyhow::Result<()> {
        let (debit, fees) = self.incremental_charge(previous)?;
        anyhow::ensure!(
            self.instruction == OrderInstruction::LimitDay
                && debit == Decimal::try_from_i128_with_scale(total, 9)?
                && fees == fee,
            "working contract cost differs from admitted funding"
        );
        Ok(())
    }

    pub(crate) fn verify_option_debit(
        &self,
        multiplier: Decimal,
        previous: Option<&Self>,
    ) -> anyhow::Result<()> {
        let (debit, fees) = self.incremental_charge(previous)?;
        let fee = Decimal::try_from_i128_with_scale(fees, 9)?;
        verify_option_charge(self.price, self.units, multiplier, debit, fee)
    }

    pub(crate) fn verify(
        &self,
        order: &PreparedOrder,
        replacement: Option<(UUID4, &PreparedOrder)>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            !self.protective_exit
                || (self.day_group.is_none()
                    && self.reopening.is_none()
                    && self.reduction.is_none()
                    && replacement.is_none()
                    && order.side() == OrderSide::Buy
                    && order.release_submission().is_some()
                    && order
                        .contract_submission()
                        .is_some_and(|event| Environment::Production
                            .account_id(order.account())
                            .is_ok_and(|id| id == event.account_id))),
            "invalid protective exit authority"
        );
        anyhow::ensure!(
            self.day_group.is_none()
                || (replacement.is_none()
                    && self.reopening.is_none()
                    && self.reduction.is_none()
                    && order.direct_submission().is_some()
                    && order.side() == OrderSide::Buy
                    && order.instruction() == OrderInstruction::LimitDay),
            "invalid DAY group authority"
        );
        let risk = &self.risk;
        let profile = &risk.profile;
        let id = order.instrument();
        let event = Self::event(replacement.map_or(order, |(_, initial)| initial))?;
        anyhow::ensure!(
            self.reopening.is_none()
                || (replacement.is_none()
                    && self.reduction.is_none()
                    && order.side() == OrderSide::Buy
                    && order.reduction.is_none()
                    && order.direct_submission().is_some()),
            "unexpected derivative reopening evidence"
        );
        // A replacement has a new request ID but no second OrderSubmitted.
        // Price and exposure belong to this revision, ownership to the first submit.
        if let Some((target, initial)) = replacement {
            anyhow::ensure!(
                self.replacement_target == Some(target)
                    && initial.instrument() == id
                    && initial.client_order_id() == order.client_order_id()
                    && initial.terms_id() == order.terms_id()
                    && event.ts_event <= order.prepared_at()
                    && order.instruction() == OrderInstruction::LimitDay
                    && self.funding.queue_debit.is_zero(),
                "invalid derivative replacement admission"
            );
        } else {
            anyhow::ensure!(
                self.replacement_target.is_none() && order.prepared_at() <= event.ts_event,
                "invalid derivative submission admission"
            );
        }
        profile.check_day(order.prepared_at())?;
        profile.check_day(self.checked_at)?;
        anyhow::ensure!(
            profile.valid_scope(order.account())
                && (order.release_submission().is_none() || order.is_derivative_release())
                && profile.strategy_id == event.strategy_id
                && order.prepared_at() <= self.checked_at
                && event.ts_event <= self.checked_at
                && self.request == order.request_id()
                && self.trigger.as_deref() == TriggerDecision::capture(order).as_ref()
                && self.submission == event.event_id
                && self.instruction == order.instruction()
                && self.price == order.native_price()
                && self.units == order.native_units(order.lots())?
                && profile.limits.len() == 1
                && risk.max_short_units.keys().all(|key| *key == id),
            "derivative admission route or request mismatch"
        );
        let lot = order.native_units(1)?;
        risk.check_contract_limits(id, order.family().context("missing contract family")?, lot)?;
        let funding = &self.funding;
        let held = funding.held;
        let projected = funding.projected;
        let delta = match order.side() {
            OrderSide::Buy => projected.checked_sub(held),
            OrderSide::Sell => held.checked_sub(projected),
        };
        anyhow::ensure!(
            held % lot == 0
                && projected % lot == 0
                && delta.is_some_and(|units| units >= self.units)
                && (order.reduction.is_none() || projected.unsigned_abs() < held.unsigned_abs())
                && (held == 0 || projected == 0 || held.signum() == projected.signum())
                && ((held < 0 || projected < 0) == order.short_strategy.is_some())
                && order
                    .short_strategy
                    .is_none_or(|strategy| strategy == profile.strategy_id),
            "invalid derivative admission exposure"
        );
        risk.check_position(id, u64::try_from(self.units)?, projected)?;
        anyhow::ensure!(
            risk.max_batch_debit_rub_nanos > 0
                && risk.min_free_rub_nanos >= 0
                && funding.debit >= Decimal::ZERO
                && funding.queue_debit >= Decimal::ZERO
                && funding.debit.max(funding.queue_debit)
                    <= Decimal::try_from_i128_with_scale(risk.max_batch_debit_rub_nanos, 9)?
                && funding.remaining
                    >= Decimal::try_from_i128_with_scale(risk.min_free_rub_nanos, 9)?
                && funding.fees_nanos >= 0
                && funding
                    .adjusted_equity_nanos
                    .checked_sub(funding.fees_nanos)
                    .is_some_and(|net| net
                        > profile.opening_equity_rub_nanos - profile.max_daily_loss_rub_nanos),
            "derivative admission exceeds debit, free cash or loss limits"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::OrderSide,
        identifiers::AccountId,
        types::{Currency, Money},
    };
    use rust_decimal::Decimal;

    use super::*;
    use crate::{orders::tests::fixture, production_risk::tests::setup};

    fn risk() -> ProductionDerivativeRisk {
        ProductionDerivativeRisk {
            profile: setup().0,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        }
    }

    #[rstest::rstest]
    #[case("limits")]
    #[case("max_short_units")]
    fn derivative_profile_rejects_duplicate_instrument_limits(#[case] field: &str) {
        let mut profile = risk();
        let id = InstrumentId::from("SRH7-SPBFUT.MOEX");
        let other = InstrumentId::from("SRM7-SPBFUT.MOEX");
        let limit = profile.profile.limits.values().next().unwrap().clone();
        profile.profile.limits = HashMap::from([(id, limit.clone()), (other, limit)]);
        profile.max_short_units = HashMap::from([(id, 1), (other, 2)]);
        let encoded = serde_json::to_string(&profile).unwrap();
        assert_eq!(
            serde_json::from_str::<ProductionDerivativeRisk>(&encoded).unwrap(),
            profile
        );

        // Replace only the selected map's second ID with an escaped copy of the first.
        let (prefix, rest) = encoded.split_once(&format!(r#""{field}":"#)).unwrap();
        let duplicate = rest.replacen("SRM7-", r"SR\u00487-", 1);
        let invalid = format!(r#"{prefix}"{field}":{duplicate}"#);
        let error = serde_json::from_str::<ProductionDerivativeRisk>(&invalid).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("duplicate instrument risk limit")
        );
    }

    fn contract(
        symbol: &str,
        family: InstrumentFamily,
        quantity: i64,
    ) -> (VerifiedInstrument, crate::accounts::Holding) {
        let (mut item, _) = fixture();
        let instrument = InstrumentId::from(symbol);
        item.manifest.family = family;
        item.manifest.mapping.instrument = instrument;
        item.manifest.mapping.uid = format!("uid-{symbol}");
        item.manifest.position_uid = format!("position-{symbol}");
        let holding = crate::accounts::Holding {
            instrument,
            uid: item.manifest.mapping.uid.clone(),
            position_uid: item.manifest.position_uid.clone(),
            terms_id: item.terms_id.clone(),
            unblocked: quantity,
            blocked: 0,
            quantity,
        };
        (item, holding)
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, 20, true, true)]
    #[case(InstrumentFamily::Future, 30, true, false)]
    #[case(InstrumentFamily::Future, -10, true, true)]
    #[case(InstrumentFamily::Future, -20, true, false)]
    #[case(InstrumentFamily::Option, 30, true, false)]
    #[case(InstrumentFamily::Option, -10, true, false)]
    #[case(InstrumentFamily::Option, 10, false, false)]
    #[case(InstrumentFamily::Future, 0, false, true)]
    #[case(InstrumentFamily::Bond, 100, false, true)]
    fn derivative_portfolio_limits_each_held_contract(
        #[case] family: InstrumentFamily,
        #[case] quantity: i64,
        #[case] authorized: bool,
        #[case] allowed: bool,
        #[values(false, true)] closing: bool,
    ) {
        let mut risk = risk();
        let (_, mut snapshot, now) = setup();
        let id = fixture().0.manifest.mapping.instrument;
        let (target, held) = contract(&id.to_string(), InstrumentFamily::Future, 10);
        let (peer, mut other) = contract("PEER.MOEX", family, quantity);

        if authorized {
            risk.profile
                .limits
                .insert(other.instrument, risk.profile.limits[&id].clone());
            if family == InstrumentFamily::Future {
                risk.max_short_units.insert(other.instrument, 10);
            }
        }

        if quantity > 0 {
            other.blocked = 10;
            other.unblocked -= 10;
        }
        let listings = [target, peer];
        risk.validate_scope(&snapshot.account, risk.profile.strategy_id, &listings)
            .unwrap();
        snapshot.holdings = vec![held, other];
        let projected = if closing { 0 } else { 20 };
        let result = risk.check_portfolio(
            &listings,
            &[&snapshot],
            [(id, 10, projected)],
            Some(&[]),
            0,
            now,
        );
        assert_eq!(result.is_ok(), allowed || closing, "{result:?}");
    }

    #[rstest::rstest]
    #[case("scope")]
    #[case("account")]
    #[case("uid")]
    #[case("position")]
    #[case("terms")]
    #[case("blocked")]
    #[case("duplicate")]
    #[case("lot")]
    #[case("quantity")]
    #[case("missing")]
    fn derivative_portfolio_checks_every_observation_even_on_exit(#[case] change: &str) {
        let risk = risk();
        let (_, mut snapshot, now) = setup();
        let id = fixture().0.manifest.mapping.instrument;
        let (target, held) = contract(&id.to_string(), InstrumentFamily::Future, 10);
        snapshot.holdings.push(held.clone());
        let mut other = snapshot.clone();
        let row = &mut other.holdings[0];

        match change {
            "scope" => row.instrument = InstrumentId::from("OTHER.MOEX"),
            "account" => other.account = "other".into(),
            "uid" => row.uid.push('x'),
            "position" => row.position_uid.push('x'),
            "terms" => row.terms_id.push('x'),
            "blocked" => row.blocked = 10,
            "duplicate" => other.holdings.push(held),
            "lot" => {
                row.quantity = 9;
                row.unblocked = 9;
            }
            "quantity" => {
                row.quantity = 20;
                row.unblocked = 20;
            }
            "missing" => other.holdings.clear(),
            _ => unreachable!(),
        }
        assert!(
            risk.check_portfolio(
                &[target],
                &[&snapshot, &other, &snapshot],
                [(id, 10, 0)],
                Some(&[]),
                0,
                now,
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    #[case(-30)]
    #[case(30)]
    fn derivative_portfolio_never_funds_an_increase_with_an_unfilled_exit(#[case] quantity: i64) {
        let mut risk = risk();
        let (_, mut snapshot, now) = setup();
        let id = fixture().0.manifest.mapping.instrument;
        let (target, held) = contract(&id.to_string(), InstrumentFamily::Future, quantity);
        let (peer, other) = contract("PEER.MOEX", InstrumentFamily::Option, 10);
        let second = other.instrument;
        risk.profile
            .limits
            .insert(second, risk.profile.limits[&id].clone());
        risk.max_short_units.insert(id, 20);
        snapshot.holdings = vec![held, other];
        let listings = [target, peer];
        let check = |next| {
            risk.check_portfolio(
                &listings,
                &[&snapshot],
                [(id, quantity, quantity.signum() * 10), (second, 10, next)],
                Some(&[]),
                0,
                now,
            )
        };
        check(0).unwrap();
        assert!(check(20).is_err());
        assert!(check(-10).is_err());
    }

    fn rub(nanos: i64) -> Money {
        Money::from_decimal_exact(Decimal::new(nanos, 9), Currency::RUB()).unwrap()
    }

    #[rstest::rstest]
    fn derivative_profile_requires_routing_day_and_explicit_futures_short_limit() {
        let mut risk = risk();
        let (_, _, now) = setup();
        let (mut item, _) = fixture();
        let id = item.manifest.mapping.instrument;
        let account = risk.profile.broker_account.clone();
        let strategy = risk.profile.strategy_id;
        let validate = |risk: &ProductionDerivativeRisk, item: &VerifiedInstrument, at| {
            risk.validate(&account, strategy, std::slice::from_ref(item), at)
        };
        assert!(validate(&risk, &item, now).is_err());
        item.manifest.family = InstrumentFamily::Option;
        validate(&risk, &item, now).unwrap();
        risk.max_short_units.insert(id, 10);
        assert!(validate(&risk, &item, now).is_err());
        item.manifest.family = InstrumentFamily::Future;
        validate(&risk, &item, now).unwrap();
        assert!(validate(&risk, &item, (now.as_u64() + 86_400_000_000_000).into()).is_err());
        assert!(
            risk.validate("other", strategy, std::slice::from_ref(&item), now)
                .is_err()
        );
        assert!(
            risk.validate(
                &account,
                StrategyId::from("OTHER-001"),
                std::slice::from_ref(&item),
                now
            )
            .is_err()
        );
        risk.max_short_units.insert(id, 9);
        assert!(validate(&risk, &item, now).is_err());
    }

    #[rstest::rstest]
    fn derivative_batch_rejects_mixed_evidence_and_unfunded_credits() {
        let risk = risk();
        let first = DerivativeOrderPreview {
            account_id: AccountId::from("TBANK_SANDBOX-123"),
            instrument_id: fixture().0.manifest.mapping.instrument,
            side: OrderSide::Buy,
            lots: 1,
            max_lots: 2,
            position_units: 0,
            projected_units: 10,
            required_cash: rub(40),
            remaining_cash: rub(60),
            commission: rub(1),
            exchange_limit_orders: true,
            observed_at: setup().2,
        };
        let second = DerivativeOrderPreview {
            position_units: 10,
            projected_units: 20,
            remaining_cash: rub(20),
            ..first
        };
        assert_eq!(risk.check_batch(&[first, second]).unwrap(), 2);
        let usd =
            |nanos| Money::from_decimal_exact(Decimal::new(nanos, 9), Currency::USD()).unwrap();

        for changed in [
            DerivativeOrderPreview {
                account_id: AccountId::from("TBANK_PRODUCTION-123"),
                ..second
            },
            DerivativeOrderPreview {
                observed_at: 1.into(),
                ..second
            },
            DerivativeOrderPreview {
                side: OrderSide::Sell,
                ..second
            },
            DerivativeOrderPreview {
                max_lots: 0,
                ..second
            },
            DerivativeOrderPreview { lots: 0, ..second },
            DerivativeOrderPreview {
                required_cash: usd(40),
                ..second
            },
            DerivativeOrderPreview {
                remaining_cash: usd(20),
                ..second
            },
            DerivativeOrderPreview {
                commission: usd(1),
                ..second
            },
            DerivativeOrderPreview {
                remaining_cash: rub(21),
                ..second
            },
            DerivativeOrderPreview {
                remaining_cash: rub(19),
                ..second
            },
        ] {
            assert!(risk.check_batch(&[first, changed]).is_err());
        }
    }

    #[rstest::rstest]
    fn derivative_profile_caps_signed_positions_and_aggregate_debits() {
        let mut risk = risk();
        let id = fixture().0.manifest.mapping.instrument;
        let other = InstrumentId::from("SECOND.MOEX");
        risk.profile
            .limits
            .insert(other, risk.profile.limits[&id].clone());
        let first = DerivativeOrderPreview {
            account_id: AccountId::from("TBANK-123"),
            instrument_id: id,
            side: OrderSide::Sell,
            lots: 1,
            max_lots: 2,
            position_units: 0,
            projected_units: -10,
            required_cash: rub(60),
            remaining_cash: rub(50),
            commission: rub(1),
            exchange_limit_orders: true,
            observed_at: setup().2,
        };
        assert!(risk.check_batch(&[first]).is_err());
        risk.max_short_units.insert(id, 10);
        let mut second = DerivativeOrderPreview {
            instrument_id: other,
            side: OrderSide::Buy,
            position_units: 10,
            projected_units: 20,
            required_cash: rub(40),
            remaining_cash: rub(10),
            commission: rub(2),
            ..first
        };
        assert_eq!(risk.check_batch(&[first, second]).unwrap(), 3);
        second.required_cash = rub(41);
        assert!(risk.check_batch(&[first, second]).is_err());
        second.required_cash = rub(40);
        second.remaining_cash = rub(9);
        assert!(risk.check_batch(&[first, second]).is_err());
        second.remaining_cash = rub(10);
        second.projected_units = 30;
        assert!(risk.check_batch(&[first, second]).is_err());
        second.projected_units = 20;
        second.position_units = 0;
        risk.profile.limits.get_mut(&other).unwrap().max_order_units = 10;
        assert!(risk.check_batch(&[first, second]).is_err());
    }

    #[rstest::rstest]
    fn derivative_profile_checks_fees_and_transfers_at_every_observation() {
        let risk = risk();
        let (_, snapshot, now) = setup();
        let mut better = snapshot.clone();
        better
            .reported_portfolio_value
            .as_mut()
            .unwrap()
            .amount_nanos += 10;
        let checks = [&better, &snapshot, &better];
        risk.check_observations(&checks, Some(&[]), 0, now).unwrap();
        assert!(risk.check_observations(&checks, Some(&[]), 1, now).is_err());
        assert!(risk.check_observations(&checks, None, 0, now).is_err());
        let deposit = CashTransferPosting {
            operation_id: "deposit".into(),
            at: now,
            amount_nanos: 1,
        };
        assert!(
            risk.check_observations(&checks, Some(&[deposit]), 0, now)
                .is_err()
        );
        assert!(
            risk.check_observations(
                &checks,
                Some(&[]),
                0,
                (now.as_u64() + 86_400_000_000_000).into()
            )
            .is_err()
        );
    }
}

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

//! Sandbox bond fills and settlement on the native client clock.

use std::ops::DerefMut;

use nautilus_common::messages::execution::bond::BondExecutionCandidate;
use nautilus_model::enums::OrderSide;

use super::*;

pub(super) struct BondSession {
    pub(super) core: Rc<RefCell<ExecutionClientCore>>,
    pub(super) factory: OrderEventFactory,
    pub(super) clock: Rc<RefCell<dyn Clock>>,
    pub(super) cache: Rc<RefCell<Cache>>,
    pub(super) inner: Rc<RefCell<SandboxInner>>,
}

impl BondSession {
    fn account_id(&self) -> AccountId {
        self.core.borrow().account_id
    }

    fn client_id(&self) -> ClientId {
        self.core.borrow().client_id
    }

    fn venue(&self) -> Venue {
        self.core.borrow().venue
    }

    fn is_connected(&self) -> bool {
        self.core.borrow().session_established()
    }

    pub(super) fn send_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> UUID4 {
        let ts_init = self.clock.borrow().timestamp_ns();
        let state = self
            .factory
            .generate_account_state(balances, margins, reported, ts_event, ts_init, info);
        let endpoint = MessagingSwitchboard::portfolio_update_account();
        msgbus::send_account_state(endpoint, &state);
        state.event_id
    }

    /// Apply one reserved execution against the client's observed quote.
    /// The bound ledger and cached native order advance together before publication.
    ///
    /// # Errors
    /// Returns an error if the account, reservation, market data or financial evidence is invalid.
    pub(super) fn execute_bond_limit(
        &self,
        mut wallet: impl DerefMut<Target = FinancialProjection>,
        book: &TermsBook,
        event: FinancialEvent,
        max_age_ns: u64,
    ) -> anyhow::Result<Option<(BondFillPreview, FinancialReceipt)>> {
        let projection = &mut *wallet;
        let instrument = match &event.action {
            FinancialAction::ExecuteReservedBondOrder { quote, .. }
            | FinancialAction::PartiallyExecuteReservedBondOrder { quote, .. } => quote.instrument,
            _ => anyhow::bail!("expected reserved sandbox bond execution"),
        };
        let now = self.clock.borrow().timestamp_ns();
        anyhow::ensure!(
            self.is_connected()
                && self.core.borrow().is_started()
                && instrument.venue == self.venue()
                && projection.next_bond_deadline().is_none_or(|at| now < at)
                && self
                    .cache
                    .borrow()
                    .sandbox_bond_owner(self.account_id(), projection)?
                    == (self.client_id(), self.venue()),
            "sandbox bond session or settlement clock mismatch"
        );
        let account = self.account_id();
        let mut staged = projection.clone();
        staged.apply(book, event.clone())?;
        let events = self
            .cache
            .borrow()
            .sandbox_bond_observations(account, projection, &staged, book)?;
        anyhow::ensure!(
            matches!(events.as_slice(), [OrderEventAny::Filled(_)]),
            "expected native bond fill"
        );
        let result = self
            .inner
            .borrow_mut()
            .matching_engines
            .get_mut(&instrument)
            .ok_or_else(|| anyhow::anyhow!("missing observed sandbox bond market"))?
            .execute_sandbox_bond_limit(projection, book, event, max_age_ns)?;

        if result.is_some() {
            self.cache
                .borrow_mut()
                .apply_bond_order_observations(account, &events)?;
            self.cache
                .borrow()
                .sync_sandbox_bond_positions(account, projection)?;
            drop(wallet);
            publish_bond_observations(&events);
        }
        Ok(result)
    }

    /// Process the earliest due expiration or settlement for the bound wallet.
    /// A cash change commits only after the native account handler acknowledges
    /// the exact balance. A failed acknowledgement requires reconciliation.
    ///
    /// # Errors
    /// Returns an error if the session changed, the deadline is premature,
    /// cash cannot be represented exactly or the account handler diverges.
    pub(super) fn advance_bond_deadline(
        &self,
        mut wallet: impl DerefMut<Target = FinancialProjection>,
        book: &TermsBook,
    ) -> anyhow::Result<Vec<FinancialReceipt>> {
        let projection = &mut *wallet;
        let account = self.account_id();
        let owner = (self.client_id(), self.venue());
        let Some(at) = projection.next_bond_deadline() else {
            anyhow::bail!("no pending sandbox bond deadline");
        };
        anyhow::ensure!(
            self.is_connected()
                && self.core.borrow().is_started()
                && at <= self.clock.borrow().timestamp_ns()
                && self
                    .cache
                    .borrow()
                    .sandbox_bond_owner(account, projection)?
                    == owner,
            "sandbox bond session or deadline mismatch"
        );
        let mut staged = projection.clone();
        let receipts = staged.advance_bond_deadline(book, at)?;
        let events = self
            .cache
            .borrow()
            .sandbox_bond_observations(account, projection, &staged, book)?;
        let currency = Currency::RUB();

        for effect in receipts
            .iter()
            .flat_map(|receipt| &receipt.calculated_effects)
        {
            anyhow::ensure!(
                effect.currency == currency,
                "unexpected sandbox bond currency"
            );
            Money::from_decimal_exact(
                Decimal::try_from_i128_with_scale(effect.amount_nanos, 9)?,
                currency,
            )?;
        }
        let Some(amount) = staged.balance(currency) else {
            anyhow::bail!("missing sandbox bond settlement balance");
        };
        anyhow::ensure!(amount >= 0, "negative sandbox bond settlement balance");

        if projection.balance(currency) != Some(amount) {
            let total =
                Money::from_decimal_exact(Decimal::try_from_i128_with_scale(amount, 9)?, currency)?;
            let balances = vec![AccountBalance::new(total, Money::zero(currency), total)];
            let id = self.send_account_state(balances, Vec::new(), false, at, None);
            let cache = self.cache.borrow();
            anyhow::ensure!(
                cache
                    .account_ref(&account)
                    .and_then(|wallet| wallet.last_event())
                    .is_some_and(|event| event.event_id == id),
                "sandbox bond account update not acknowledged"
            );
        }
        std::mem::swap(projection, &mut staged);
        if self
            .cache
            .borrow()
            .sandbox_bond_owner(account, projection)
            .ok()
            != Some(owner)
        {
            std::mem::swap(projection, &mut staged);
            anyhow::bail!("sandbox bond wallet changed during settlement");
        }
        self.cache
            .borrow_mut()
            .apply_bond_order_observations(account, &events)?;
        self.cache
            .borrow()
            .sync_sandbox_bond_positions(account, projection)?;
        drop(wallet);
        publish_bond_observations(&events);
        Ok(receipts)
    }

    fn timer_name(&self) -> String {
        format!("{}-sandbox-bond-deadline", self.client_id())
    }

    pub(super) fn disarm(&self) {
        let name = self.timer_name();
        if self.clock.borrow().next_time_ns(&name).is_some() {
            self.clock.borrow_mut().cancel_timer(&name);
        }
    }

    fn fail(&self, error: &anyhow::Error) {
        self.core.borrow().clear_session_established();
        log::error!(
            "Sandbox bond processing stopped for {}: {error:#}",
            self.client_id()
        );
    }

    pub(super) fn subscribe(
        self: &Rc<Self>,
        routes: &[SandboxBondRoute],
    ) -> Vec<(MStr<Pattern>, TypedHandler<OrderEventAny>)> {
        routes
            .iter()
            .map(|route| {
                let topic = msgbus::switchboard::get_event_order_topic(route.lane.strategy_id);
                let session = Rc::downgrade(self);
                let route = route.clone();
                let handler = TypedHandler::from(move |event: &OrderEventAny| {
                    let OrderEventAny::Accepted(accepted) = event else {
                        return;
                    };

                    if accepted.instrument_id != route.instrument
                        || accepted.account_id != route.account
                    {
                        return;
                    }
                    let Some(session) = session.upgrade() else {
                        return;
                    };
                    // DAY orders have no explicit native expiry. The ledger owns the
                    // validated deadline for both DAY and GTD reservations.
                    let result = route
                        .lane
                        .financial_order_id(route.instrument, accepted.client_order_id)
                        .and_then(|key| {
                            route
                                .projection
                                .try_borrow()?
                                .reserved_bond_order(&key)
                                .and_then(|order| order.expires_at)
                                .ok_or_else(|| anyhow::anyhow!("missing accepted bond expiry"))
                        })
                        .and_then(|at| session.arm(&route, at));
                    if let Err(e) = result {
                        session.fail(&e);
                    }
                });
                msgbus::subscribe_order_events(topic.into(), handler.clone(), Some(10));
                (topic.into(), handler)
            })
            .collect()
    }

    fn arm(self: &Rc<Self>, route: &SandboxBondRoute, at: UnixNanos) -> anyhow::Result<()> {
        let name = self.timer_name();

        if self
            .clock
            .borrow()
            .next_time_ns(&name)
            .is_some_and(|prior| prior <= at)
        {
            return Ok(());
        }
        self.disarm();
        let session = Rc::downgrade(self);
        let route = route.clone();
        let callback: Rc<dyn Fn(TimeEvent)> = Rc::new(move |_| {
            let Some(session) = session.upgrade() else {
                return;
            };
            session.disarm();
            if session.is_connected()
                && let Err(e) = session.advance_due(&route)
            {
                session.fail(&e);
            }
        });
        self.clock.borrow_mut().set_time_alert_ns(
            &name,
            at,
            Some(TimeEventCallback::from(callback)),
            Some(true),
        )?;
        Ok(())
    }

    pub(super) fn advance_due(self: &Rc<Self>, route: &SandboxBondRoute) -> anyhow::Result<()> {
        loop {
            let ledger = route.projection.try_borrow_mut()?;
            let Some(at) = ledger.next_bond_deadline() else {
                return Ok(());
            };

            if at > self.clock.borrow().timestamp_ns() {
                return self.arm(route, at);
            }
            self.advance_bond_deadline(ledger, &route.book)?;
        }
    }

    pub(super) fn on_quote(self: &Rc<Self>, route: &SandboxBondRoute, tick: &QuoteTick) {
        if !self.is_connected() || !self.cache.borrow().is_sandbox_bond_account(route.account) {
            return;
        }

        if let Err(e) = self
            .advance_due(route)
            .and_then(|()| self.match_orders(route, tick))
        {
            self.fail(&e);
        }
    }

    fn match_orders(
        self: &Rc<Self>,
        route: &SandboxBondRoute,
        tick: &QuoteTick,
    ) -> anyhow::Result<()> {
        let now = self.clock.borrow().timestamp_ns();

        if !route.evidence.automatic_execution_enabled()
            || tick.ts_init > now
            || tick.ts_event > now
            || now.as_u64() - tick.ts_event.as_u64() > route.max_age_ns
            || tick.bid_price >= tick.ask_price
            || self
                .inner
                .borrow()
                .matching_engines
                .get(&route.instrument)
                .and_then(OrderMatchingEngine::sandbox_bond_quote)
                .as_ref()
                != Some(tick)
        {
            return Ok(());
        }
        let mut orders = Vec::new();
        {
            let ledger = route.projection.try_borrow()?;
            let cache = self.cache.borrow();

            for order in cache.orders_open(
                None,
                Some(&route.instrument),
                Some(&route.lane.strategy_id),
                Some(&route.account),
                None,
            ) {
                let id = order.client_order_id();
                let key = route.lane.financial_order_id(route.instrument, id)?;
                let reservation = ledger
                    .reserved_bond_order(&key)
                    .ok_or_else(|| anyhow::anyhow!("unreserved sandbox bond order"))?;
                let buy = reservation.delta > Decimal::ZERO;
                let limit = reservation.limit.clean_percent;
                let price = if buy { tick.ask_price } else { tick.bid_price };
                if (buy && price.as_decimal() <= limit) || (!buy && price.as_decimal() >= limit) {
                    orders.push((
                        buy,
                        if buy { -limit } else { limit },
                        reservation.reservation_sequence,
                        id,
                        key,
                        price,
                    ));
                }
            }
        }
        orders.sort_unstable_by_key(|row| (row.0, row.1, row.2));
        // A resting order without full executable evidence holds its price-time priority.
        let mut blocked = None;

        for (buy, _, sequence, id, key, price) in orders {
            if blocked == Some(buy) {
                continue;
            }
            // An earlier fill callback can cancel a later order in this price-time queue.
            let ledger = route.projection.try_borrow_mut()?;
            let Some(reservation) = ledger.reserved_bond_order(&key) else {
                anyhow::ensure!(
                    self.cache
                        .borrow()
                        .order(&id)
                        .is_some_and(|order| order.is_closed()),
                    "missing sandbox bond reservation"
                );
                continue;
            };
            // A fill callback may have replaced a later order. Its new priority
            // and price only apply to the next quote.
            if reservation.reservation_sequence != sequence {
                continue;
            }
            let remaining = reservation.delta.abs();
            let side = if buy { OrderSide::Buy } else { OrderSide::Sell };
            let Some(available) = self
                .inner
                .borrow()
                .matching_engines
                .get(&route.instrument)
                .and_then(|engine| engine.sandbox_bond_available_quantity(tick, side))
            else {
                break;
            };
            let units = remaining.min(available);
            let quantity = units
                - units
                    .checked_rem(reservation.bond.lot_size())
                    .ok_or_else(|| anyhow::anyhow!("invalid sandbox bond lot"))?;
            let partial = (quantity < remaining).then_some(quantity);

            if quantity.is_zero()
                || (partial.is_some() && !route.evidence.partial_execution_enabled())
            {
                blocked = Some(buy);
                continue;
            }
            let candidate = BondExecutionCandidate {
                instrument: route.instrument,
                client_order_id: id,
                reservation,
                clean_price: price,
                quantity,
                now,
            };
            let Some(fill) = route.evidence.execution(&candidate)? else {
                blocked = Some(buy);
                continue;
            };
            anyhow::ensure!(
                fill.instrument == route.instrument
                    && fill.client_order_id == id
                    && fill.quote.clean_percent == price.as_decimal()
                    && (1..=route.max_age_ns).contains(&fill.max_age_ns),
                "sandbox bond execution evidence mismatch"
            );
            let clock = BondCommandClock::next(&ledger, now, fill.source_sha256.clone())?;
            let max_age_ns = fill.max_age_ns;
            let event = route.lane.execution_slice_event(fill, partial, &clock)?;

            if self
                .execute_bond_limit(ledger, &route.book, event, max_age_ns)?
                .is_none()
                || partial.is_some()
            {
                blocked = Some(buy);
            }
        }

        if let Some(at) = route.projection.try_borrow()?.next_bond_deadline() {
            self.arm(route, at)?;
        }
        Ok(())
    }
}

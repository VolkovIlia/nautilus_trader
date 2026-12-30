//! Serialize class replacements against the broker and the live cache.

use std::fmt::Debug;

use super::*;
use crate::{order_journal::OrderJournal, orders::command_time_left};

struct Snapshot {
    other: HashMap<InstrumentId, Decimal>,
    delivery_entry: Option<OrderAny>,
    group: Vec<OrderAny>,
    native: AccountState,
    units: Decimal,
}

impl Snapshot {
    // Keep the remaining targets in command order, followed by stable peers.
    fn capture(
        cache: &Cache,
        client: ClientId,
        account: AccountId,
        commands: &[ModifyOrder],
    ) -> anyhow::Result<Self> {
        let first = commands.first().context("missing class modification")?;
        let mut group = Vec::new();

        for cmd in commands {
            let order = cache.try_order_owned(&cmd.client_order_id)?;
            anyhow::ensure!(
                cache.client_id(&cmd.client_order_id) == Some(&client)
                    && order.trader_id() == cmd.trader_id
                    && cmd.client_id.is_none_or(|id| id == client)
                    && order.account_id() == Some(account)
                    && order.instrument_id() == cmd.instrument_id
                    && order.strategy_id() == cmd.strategy_id
                    && order.venue_order_id().is_some()
                    && order.venue_order_id() == cmd.venue_order_id
                    && order.filled_qty().is_zero()
                    && order.has_only_pending_command(OrderStatus::PendingUpdate, cmd.command_id),
                "class modification differs from pending native request"
            );

            if commands.len() > 1 {
                let quantity = cmd.quantity.unwrap_or(order.quantity());
                anyhow::ensure!(
                    !order.is_reduce_only()
                        && quantity.non_zero()
                        && quantity <= order.quantity()
                        && (quantity < order.quantity()
                            || cmd.price.is_some_and(|price| Some(price) != order.price()))
                        && crate::recovery::independent_day_limit(&order)
                        && order.exec_algorithm_id().is_none(),
                    "batch modification requires independent price changes or quantity reductions"
                );
            }
            group.push(order);
        }

        crate::execution_client::validate_modify_inventory(cache, account, commands)?;

        for peer in cache.orders_open_refs(None, None, None, Some(&account), None) {
            let id = peer.client_order_id();
            if commands.iter().any(|cmd| cmd.client_order_id == id) {
                continue;
            }
            anyhow::ensure!(
                cache.client_id(&id) == Some(&client)
                    && peer.strategy_id() == first.strategy_id
                    && matches!(
                        peer.status(),
                        OrderStatus::Accepted | OrderStatus::PartiallyFilled
                    )
                    && !peer.has_pending_cancel_command()
                    && !peer.has_pending_update_command(),
                "unstable class replacement peer"
            );
            group.push(cache.try_order_owned(&id)?);
        }
        let native = cache
            .try_account(&account)?
            .last_event()
            .context("missing native class wallet")?;
        let other = other_inventory(cache, first.trader_id, account, first.instrument_id)?;
        let positions =
            cache.positions(None, Some(&first.instrument_id), None, Some(&account), None);

        if matches!(
            cache.instrument(&first.instrument_id),
            Some(InstrumentAny::FuturesContract(_) | InstrumentAny::OptionContract(_))
        ) {
            for cmd in commands {
                verify_derivative_inventory(
                    cache,
                    (client, account),
                    &positions,
                    cmd.trader_id,
                    cmd.instrument_id,
                    cmd.strategy_id,
                    cmd.client_order_id,
                )?;
            }
        }
        let units = positions
            .iter()
            .try_fold(Decimal::ZERO, |total, position| {
                total
                    .checked_add(position.signed_qty)
                    .context("class position overflow")
            })?;
        let delivery_entry = delivery_sale_entry(cache, client, account, &group[0], units)?;
        Ok(Self {
            other,
            delivery_entry,
            group,
            native,
            units,
        })
    }

    fn verify_applied(&self, prior: &OrderUpdated) -> anyhow::Result<()> {
        let order = self
            .group
            .iter()
            .find(|o| o.client_order_id() == prior.client_order_id)
            .context("previous class replacement no longer working")?;
        let applied = order.events_ref().iter().any(|event| {
            matches!(event, OrderEventAny::Updated(update) if update.event_id == prior.event_id)
        });
        anyhow::ensure!(
            applied
                && order.status() == OrderStatus::Accepted
                && order.filled_qty().is_zero()
                && order.venue_order_id() == prior.venue_order_id
                && order.price() == prior.price
                && order.quantity() == prior.quantity,
            "previous class replacement not applied"
        );
        Ok(())
    }
}

struct Pending {
    prior: OrderUpdated,
    remaining: Vec<ModifyOrder>,
    reply: tokio::sync::oneshot::Sender<anyhow::Result<Snapshot>>,
}

// The worker owns the command permit but only the node may read the cache.
#[derive(Clone, Default)]
pub(super) struct AmendmentSync(Arc<Mutex<Option<Pending>>>);

impl Debug for AmendmentSync {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(AmendmentSync))
            .finish_non_exhaustive()
    }
}

impl AmendmentSync {
    async fn snapshot(
        &self,
        prior: OrderUpdated,
        remaining: &[ModifyOrder],
        max_age: u64,
    ) -> anyhow::Result<Snapshot> {
        let next = remaining
            .first()
            .context("missing next class replacement")?;
        let wait = command_time_left(next.ts_init, clock(), max_age)?;
        let (reply, receive) = tokio::sync::oneshot::channel();
        *self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("amendment snapshot lock poisoned"))? = Some(Pending {
            prior,
            remaining: remaining.to_vec(),
            reply,
        });
        tokio::time::timeout(wait, receive).await??
    }

    pub(super) fn answer(
        &self,
        view: &CacheView,
        client: ClientId,
        account: AccountId,
    ) -> anyhow::Result<bool> {
        let mut slot = self
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("amendment snapshot lock poisoned"))?;
        let Some(waiting) = slot.as_ref() else {
            return Ok(false);
        };

        if waiting.reply.is_closed() {
            slot.take();
            return Ok(false);
        }
        let cache = view.try_borrow()?;
        // A timer tick may run between publication and application. The
        // confirmed update carries the replacement command UUID as event ID.
        if cache
            .order(&waiting.prior.client_order_id)
            .is_some_and(|order| {
                order.is_pending_update()
                    && order.has_pending_command(OrderStatus::PendingUpdate, waiting.prior.event_id)
                    && !order.has_pending_cancel_command()
                    && order.filled_qty().is_zero()
            })
        {
            return Ok(true);
        }
        let pending = slot.take().context("missing pending amendment")?;
        drop(slot);
        let result =
            Snapshot::capture(&cache, client, account, &pending.remaining).and_then(|snapshot| {
                snapshot.verify_applied(&pending.prior)?;
                Ok(snapshot)
            });
        let _ = pending.reply.send(result);
        Ok(true)
    }
}

impl ClassExecutionClient {
    pub(super) fn schedule_modifications(
        &self,
        commands: Vec<ModifyOrder>,
        dispatch: Dispatch,
    ) -> anyhow::Result<()> {
        let cmd = commands.first().context("missing class modification")?;
        anyhow::ensure!(
            self.connected
                && self.admission.state() == ClassAdmission::Ready
                && !self.submission_disabled()
                && !self.observes_production_derivative()
                && (self.derivative_mode == DerivativeMode::Standard
                    || self.derivative_mode.allows_day())
                && !self.delivery_enabled
                && cmd.trader_id == self.trader
                && self.scope.listing(cmd.instrument_id).is_ok(),
            "class modification unavailable"
        );
        let permit = reserve_command(&self.commands)?;
        let cache = self.cache.try_borrow()?;
        self.interrupted_releases
            .try_borrow()?
            .require_clear(&cache, self.account)?;
        let snapshot = Snapshot::capture(&cache, self.id, self.account, &commands)?;
        let group = &snapshot.group;
        let cached = &group[0];

        if self.derivative_mode.allows_day() {
            let profile = self
                .derivative_cancel_profile
                .as_ref()
                .context("missing derivative profile")?;
            anyhow::ensure!(
                commands.iter().zip(group).all(|(command, order)| {
                    command.strategy_id == profile.strategy_id
                        && profile.limits.contains_key(&command.instrument_id)
                        && order.order_side() == OrderSide::Buy
                        && !order.is_reduce_only()
                        && crate::recovery::independent_day_limit(order)
                        && command
                            .quantity
                            .is_none_or(|quantity| quantity <= order.quantity())
                }),
                "expected profiled derivative DAY purchase amendment"
            );
        }
        let mut opening = None;
        let reduction = if cached.is_reduce_only() {
            let target = *cache
                .position_id(&cmd.client_order_id)
                .context("missing class reduction position")?;
            anyhow::ensure!(
                group.len() == 1
                    && target
                        == nautilus_common::cache::netting_position_id(
                            cmd.instrument_id,
                            cmd.strategy_id
                        )
                    && cached.position_id().is_none_or(|id| id == target),
                "class reduction requires its own netting position"
            );
            let entry = class_reduction_entry(cached, &cache, self.id, self.account, target)?;
            // A replacement must still reduce the position held when the
            // original order was created, even if the netting ID was reused.
            opening =
                submission::DerivativeOpening::for_reduction(&cache, &entry, cached.ts_init())?;
            Some((target, entry))
        } else {
            None
        };

        let economics = commands
            .iter()
            .zip(group)
            .map(|(cmd, order)| match self.scope.verified.manifest.family {
                InstrumentFamily::Bond => self.reported_bond_modify_economics(cmd, order).map(Some),
                InstrumentFamily::Currency if self.scope.asset_wallet.is_some() => Ok(None),
                InstrumentFamily::Future | InstrumentFamily::Option => Ok(None),
                _ => anyhow::bail!("unsupported class modification"),
            })
            .collect::<anyhow::Result<Vec<_>>>()?;
        let worker = Worker {
            client: self.client.clone(),
            scope: self.scope.select(cmd.instrument_id)?,
            account: self.account,
            id: self.id,
            bond_reference: Arc::clone(&self.bond_reference),
            sender: try_get_exec_event_sender().context("missing execution sender")?,
            reduction,
            opening,
        };
        let owner = Arc::clone(self.owner()?);
        let admission = Arc::clone(&self.admission);
        let sync = self.amendment_sync.clone();

        self.tasks.spawn(async move {
            let _permit = permit;
            let mut owner = owner.lock().await;
            let mut snapshot = snapshot;

            for (index, cost) in economics.into_iter().enumerate() {
                let cmd = &commands[index];
                let result =
                    Box::pin(worker.replace(&mut owner, &commands[index..], &snapshot, cost)).await;
                let failure = match result {
                    Ok(_) if index + 1 == commands.len() => return,
                    Ok(Some(update)) => match sync
                        .snapshot(update, &commands[index + 1..], worker.scope.max_age_ns)
                        .await
                    {
                        Ok(next) => {
                            snapshot = next;
                            continue;
                        }
                        Err(e) => e,
                    },
                    Ok(None) => anyhow::anyhow!("class order filled during batch replacement"),
                    Err(e) => {
                        if !owner.journal().proves_not_dispatched(cmd.command_id) {
                            let journal = owner.journal();
                            let next = if journal.replacement_target(cmd.command_id).is_some()
                                && journal.order(cmd.command_id).is_some_and(|intent| {
                                    intent.client_order_id() == cmd.client_order_id
                                }) {
                                ClassAdmission::Recovering(cmd.command_id)
                            } else {
                                ClassAdmission::Halted
                            };
                            admission.transition(ClassAdmission::Ready, next);
                        }
                        e
                    }
                };
                // Journaled requests, including an uncertain response, must
                // reconcile. Deny only commands proven never dispatched.
                if let Err(e) = dispatch.deny(owner.journal(), None, &worker.sender) {
                    admission.transition(admission.state(), ClassAdmission::Halted);
                    log::warn!("T-Bank modification denial delivery failed: {e:#}");
                }
                log::warn!("T-Bank class modification needs reconciliation: {failure:#}");
                return;
            }
        })?;
        Ok(())
    }
}

struct Worker {
    client: TBankClient,
    scope: ClassScope,
    account: AccountId,
    id: ClientId,
    bond_reference: Arc<RwLock<VerifiedInstrument>>,
    sender: EventSender<ExecutionEvent>,
    reduction: Option<(PositionId, OrderAny)>,
    opening: Option<submission::DerivativeOpening>,
}

impl Worker {
    async fn replace(
        &self,
        owner: &mut SandboxOrderClient,
        commands: &[ModifyOrder],
        snapshot: &Snapshot,
        economics: Option<BondOrderEconomics>,
    ) -> anyhow::Result<Option<OrderUpdated>> {
        let Self {
            client,
            scope,
            account,
            id,
            bond_reference,
            sender,
            reduction,
            opening,
        } = self;
        let (account, id) = (*account, *id);
        let group = &snapshot.group;
        let native = &snapshot.native;
        let units = snapshot.units;
        let cached = &group[0];
        let cmd = &commands[0];
        command_time_left(cmd.ts_init, clock(), scope.max_age_ns)?;
        let cut = scope
            .reconcile(client, owner, account, ClassRefresh::Current)
            .await?;
        cut.verify_evidence(native)?;
        verify_other_inventory(scope, &cut, &snapshot.other)?;

        if let Some(entry) = &snapshot.delivery_entry {
            verify_class_entry(entry, &cut.orders)?;
        }
        anyhow::ensure!(
            cut.units == units && cut.balances == native.balances,
            "class inventory changed before modification"
        );
        let target = owner.retained_request(Some(cmd.client_order_id), cmd.venue_order_id)?;
        let verified = scope.verified.refreshed(client, &scope.book).await?;
        retain_bond_reference(bond_reference, &verified)?;
        let at = clock();
        let terms = scope.book.resolve(cmd.instrument_id, at, at)?;
        let original = owner
            .journal()
            .order(target)
            .context("missing working class order")?;
        anyhow::ensure!(
            original.reduction == reduction.as_ref().map(|(id, _)| (cmd.strategy_id, *id)),
            "class replacement changed reduction target"
        );

        if let Some(opening) = opening {
            opening.verify(&cut.orders, &cut.facts)?;
        }

        if let Some((_, entry)) = reduction {
            verify_class_entry(entry, &cut.orders)?;
        }
        let family = verified.manifest.family;
        let derivative = matches!(family, InstrumentFamily::Future | InstrumentFamily::Option);
        verify_amendment_members(owner.journal(), group, derivative)?;
        let revised = prepare_remaining(
            owner.journal(),
            commands,
            group,
            &verified,
            terms,
            at,
            scope,
        )?;

        let pending = owner.journal().pending();
        anyhow::ensure!(
            pending.len() == group.len(),
            "class replacement inventory changed"
        );

        if let Some(strategy) = revised.short_strategy {
            anyhow::ensure!(
                strategy == cmd.strategy_id && units <= Decimal::ZERO,
                "short futures replacement scope changed"
            );
        }

        if group.len() > 1 || derivative {
            if reduction.is_some() {
                anyhow::ensure!(
                    units.abs() >= Decimal::from(revised.native_units(revised.lots())?),
                    "derivative reduction exceeds retained holdings"
                );
            } else {
                verify_class_peers(
                    owner.journal(),
                    cmd.trader_id,
                    &revised,
                    group,
                    &commands[1..],
                    (&cut.orders, &cut.facts),
                    cut.local_units,
                    Some(scope),
                )?;
            }
        }

        let funding = if group.len() > 1 || derivative || family == InstrumentFamily::Currency {
            verify_class_funding(
                client,
                (&revised, &[]),
                &verified,
                &cut,
                scope,
                terms,
                (owner, cmd.strategy_id, Some(target)),
            )
            .await?
            .2
        } else {
            None
        };

        if let Some(admitted) = economics {
            verify_bond_replacement(&revised, &verified, terms, &admitted, &cut.balances, units)?;
        } else if !derivative {
            verify_deliverable_replacement(
                &revised,
                &verified,
                terms,
                scope.asset_wallet.context("missing delivery wallet")?,
                &cut.balances,
                units,
            )?;
        }

        if family == InstrumentFamily::Currency {
            let (rub, delivery) =
                delivery_wallets(&cut.balances, crate::accounts::delivery_asset(&verified)?)?;

            if revised.side() == OrderSide::Sell {
                anyhow::ensure!(
                    cut.local_units >= Decimal::from(revised.native_units(revised.lots())?),
                    "replacement exceeds locally acquired delivery inventory"
                );
            }
            let available = replacement_delivery_units(original, delivery)?;
            let preview = client
                .sandbox_delivery_replacement_estimate(&revised, original, terms)
                .await?;
            verify_delivery_budget(&revised, &verified, terms, &preview)?;
            let cash = if revised.side() == OrderSide::Sell {
                rub.free
            } else {
                rub.total
            };
            preview.verify_delivery_coverage(&revised, cash, available)?;
        } else {
            crate::risk::check_class_capacity(client, &revised, Some(original), terms).await?;
        }

        refresh_class_peers(owner, Some(target)).await?;
        let observed = owner.recover(target).await?;
        let original = owner
            .journal()
            .order(target)
            .context("missing original class order")?;
        let report = reports::order_report(account, original, &observed)?;
        crate::recovery::verify_order_report_identity(cached, cmd.trader_id, &report)?;
        let active = owner.active_requests().await?;

        if group.len() > 1 {
            verify_replacement_group(owner.journal(), target, &revised, scope)?;
            anyhow::ensure!(
                owner.journal().pending() == pending
                    && active == pending.iter().map(ToString::to_string).collect(),
                "broker inventory changed before class modification"
            );
        } else {
            owner.journal().verify_working_limits(&[target])?;
            anyhow::ensure!(
                ClassScope::working_intent(owner.journal(), &active)?.request_id() == target,
                "broker inventory changed before class modification"
            );
        }
        client
            .trading_status(&verified.manifest.mapping)
            .await?
            .require_exchange_order(revised.instruction())?;

        if family == InstrumentFamily::Bond {
            // The refreshed economics already matched the risk admission above.
            bond::confirm_price(
                client,
                &revised,
                &verified,
                scope,
                verified.bond_accrued()?,
                cmd.ts_init,
            )
            .await?;
        }
        let slot = owner
            .reserve_dispatch(
                &revised,
                scope.max_age_ns,
                Some(&scope.book),
                Some((cmd.ts_init, scope.max_age_ns)),
            )
            .await?;
        let now = clock();
        verified.require_derivative_window(now)?;
        if family == InstrumentFamily::Bond {
            verified.require_bond_window(cmd.ts_init, now)?;
        }
        cut.require_fresh(now, scope.max_age_ns)?;
        command_time_left(cmd.ts_init, now, scope.max_age_ns)?;
        let request = owner
            .replace_class_limit(target, revised, cached, slot, funding)
            .await?;
        let updates = retained_replacement_updates(owner.journal(), request, cached)?;
        let [OrderEventAny::Updated(update)] = updates.as_slice() else {
            anyhow::bail!("expected one confirmed class replacement");
        };

        // The live order can fill between ReplaceOrder and the account read.
        // Keep the fill path ordered by venue identity and execution facts.
        if owner
            .journal()
            .latest(request)
            .is_some_and(|obs| obs.lots_executed == 0)
        {
            let after = scope
                .reconcile(client, owner, account, ClassRefresh::Current)
                .await?;
            let report = after
                .orders
                .iter()
                .find(|row| {
                    row.client_order_id == Some(cmd.client_order_id)
                        && Some(row.venue_order_id) == update.venue_order_id
                })
                .context("replacement missing from reconciled orders")?;

            if report.order_status == OrderStatus::Accepted && report.filled_qty.is_zero() {
                after.require_fresh(clock(), scope.max_age_ns)?;
                after.verify_evidence(native)?;
                anyhow::ensure!(
                    after.units == units
                        && after.facts.len() == cut.facts.len()
                        && after
                            .facts
                            .iter()
                            .zip(&cut.facts)
                            .all(|(next, prior)| next.same_execution(prior)
                                && next.commission == prior.commission)
                        && after.deliveries == cut.deliveries,
                    "class executions changed during replacement"
                );
                publish_resting_order(
                    report,
                    Some(*update),
                    after.account_state(account, scope),
                    sender,
                )?;
                publish_confirmed_order(id, report.clone(), Vec::new(), sender)?;
                return Ok(Some(*update));
            }
        }
        send(
            sender,
            ExecutionEvent::Order(OrderEventAny::Updated(*update)),
        )?;
        publish_order(
            client,
            owner,
            scope,
            account,
            id,
            ClassPublication::Existing(request),
            sender,
        )
        .await?;
        Ok(None)
    }
}

// Shared derivative wallets require the original strategy and all peer
// executions. Mixed delivery wallets allow only unfilled independent peers.
pub(super) fn verify_replacement_group(
    journal: &OrderJournal,
    target: UUID4,
    revised: &PreparedOrder,
    scope: &ClassScope,
) -> anyhow::Result<()> {
    if scope.multiple_contracts() {
        return journal.verify_derivative_replacement_group(target, revised);
    }
    let pending = journal.pending();
    if pending.iter().all(|id| {
        journal
            .order(*id)
            .is_some_and(|peer| peer.instrument() == revised.instrument())
    }) {
        return journal.verify_class_replacement(target, revised);
    }
    let original = journal
        .order(target)
        .context("missing delivery replacement target")?;
    let listing = scope.listing(revised.instrument())?;
    anyhow::ensure!(
        journal.rest_spot_baseline().is_some()
            && pending.len() > 1
            && pending.len() < crate::automatic_recovery::MAX_PENDING_ORDERS
            && pending.contains(&target)
            && revised.terms_id() == listing.terms_id
            && original.terms_id() == listing.terms_id
            && revised.uid() == listing.manifest.mapping.uid
            && revised.production_bond_nominal().is_none()
            && journal
                .submission_intent(target)?
                .list_submission()
                .is_none(),
        "invalid delivery replacement target"
    );
    revised.validate_replacement(original)?;
    journal.verify_working_limits(&pending)?;
    for id in pending {
        journal.verify_class_peer(id)?;
        if id == target {
            continue;
        }
        let peer = journal.order(id).context("missing working delivery peer")?;
        if peer.instrument() == revised.instrument() {
            journal.verify_cash_peer(peer, revised)?;
            anyhow::ensure!(
                peer.terms_id() == revised.terms_id(),
                "delivery terms changed"
            );
        } else {
            delivery_peer(Some(scope), revised, peer)?;
            anyhow::ensure!(
                peer.request_id() != revised.request_id()
                    && peer.client_order_id() != revised.client_order_id()
                    && peer.production_bond_nominal().is_none(),
                "conflicting delivery peer"
            );
        }
    }
    Ok(())
}

fn prepare_remaining(
    journal: &OrderJournal,
    commands: &[ModifyOrder],
    group: &[OrderAny],
    verified: &VerifiedInstrument,
    terms: &DatedTerms,
    at: UnixNanos,
    scope: &ClassScope,
) -> anyhow::Result<PreparedOrder> {
    anyhow::ensure!(commands.len() <= group.len(), "missing class batch targets");
    let mut first = None;

    for (cmd, order) in commands.iter().zip(group) {
        let target = journal
            .request_for_client(cmd.client_order_id)
            .context("class modification target missing")?;
        anyhow::ensure!(
            journal.proves_not_dispatched(cmd.command_id)
                && journal
                    .latest(target)
                    .is_some_and(|obs| Some(obs.venue_order_id.as_str())
                        == cmd.venue_order_id.as_ref().map(|id| id.as_str())),
            "class modification already dispatched or venue changed"
        );
        let original = journal
            .order(target)
            .context("class modification intent missing")?;
        let revised =
            original.prepare_replacement(cmd, order, verified, terms, at, scope.max_age_ns)?;
        if group.len() > 1 {
            verify_replacement_group(journal, target, &revised, scope)?;
        }

        if first.is_none() {
            first = Some(revised);
        }
    }
    first.context("empty class modification")
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        enums::{OrderType, TimeInForce},
        events::OrderPendingUpdate,
        orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
        types::{Money, Price, Quantity},
    };

    use super::*;
    use crate::orders::{BrokerOrderObservation, BrokerOrderStatus, tests::bond_fixture};

    #[rstest::rstest]
    #[case::future(false)]
    #[case::option(true)]
    fn derivative_amendment_requires_netting_route(#[case] option: bool) {
        use crate::class_execution::tests::{replay_future, replay_option};

        let account = AccountId::from("TBANK_SANDBOX-account");
        let client = ClientId::from("TBANK");
        let mut cache = Cache::default();
        let id = InstrumentId::from("CONTRACT.MOEX");
        let instrument = if option {
            InstrumentAny::OptionContract(replay_option(id))
        } else {
            InstrumentAny::FuturesContract(replay_future(id))
        };
        cache.add_instrument(instrument).unwrap();
        let total = Money::from("5000 RUB");
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new_checked(total, Money::zero(Currency::RUB()), total).unwrap()],
            vec![],
            true,
            UUID4::new(),
            10.into(),
            10.into(),
            Some(Currency::RUB()),
        );
        cache.add_account(AccountAny::from(state)).unwrap();
        cache.add_client_account(client, account);
        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(id)
            .side(OrderSide::Buy)
            .time_in_force(TimeInForce::Day)
            .quantity(Quantity::from(1))
            .price(Price::from("100.00"))
            .build();
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();
        order
            .apply(TestOrderEventStubs::accepted(
                &order,
                account,
                VenueOrderId::from("V-1"),
            ))
            .unwrap();
        let cmd = ModifyOrder::new(
            order.trader_id(),
            Some(client),
            order.strategy_id(),
            id,
            order.client_order_id(),
            order.venue_order_id(),
            None,
            Some(Price::from("99.00")),
            None,
            UUID4::new(),
            14.into(),
            None,
            None,
            None,
        );
        let marker = OrderPendingUpdate::new(
            cmd.trader_id,
            cmd.strategy_id,
            id,
            cmd.client_order_id,
            Some(account),
            UUID4::new(),
            cmd.ts_init,
            cmd.ts_init,
            false,
            cmd.venue_order_id,
            order.pending_update_quantity(cmd.quantity),
            Some(cmd.command_id),
        );
        order.apply(OrderEventAny::PendingUpdate(marker)).unwrap();
        cache.add_order(order, None, Some(client), false).unwrap();
        let commands = std::slice::from_ref(&cmd);
        Snapshot::capture(&cache, client, account, commands).unwrap();
        cache.add_client_account(client, AccountId::from("TBANK_SANDBOX-other"));
        assert!(Snapshot::capture(&cache, client, account, commands).is_err());
        cache.add_client_account(client, account);
        cache.set_strategy_oms_type(cmd.strategy_id, OmsType::Hedging);
        assert!(Snapshot::capture(&cache, client, account, commands).is_err());
    }

    #[rstest::rstest]
    #[case::buy(OrderSide::Buy)]
    #[case::sell(OrderSide::Sell)]
    fn replacements_require_applied_prefix_and_exact_pending_tail(
        #[case] side: OrderSide,
        #[values(false, true)] shrink: bool,
    ) {
        let (verified, terms) = bond_fixture();
        let scope = ClassScope {
            verified: verified.clone(),
            listings: Arc::default(),
            max_short_lots: None,
            asset_wallet: None,
            book: Arc::new(TermsBook::new(vec![terms.clone()]).unwrap()),
            max_age_ns: 20,
            max_pages: 1,
        };
        let account = AccountId::from("TBANK_SANDBOX-account");
        let client = ClientId::from("TBANK");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("batch.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        let mut cache = Cache::default();
        let total = Money::from("5000 RUB");
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![AccountBalance::new_checked(total, Money::zero(Currency::RUB()), total).unwrap()],
            vec![],
            true,
            UUID4::new(),
            10.into(),
            10.into(),
            Some(Currency::RUB()),
        );
        cache.add_account(AccountAny::from(state)).unwrap();
        cache.add_client_account(client, account);
        let mut commands = Vec::new();
        let mut reports = Vec::new();

        for id in ["first", "second"] {
            let original = PreparedOrder::prepare(
                "account",
                UUID4::new(),
                ClientOrderId::from(id),
                &verified,
                &terms,
                side,
                OrderInstruction::LimitDay,
                Decimal::from(2),
                Some(Decimal::from(100)),
                11.into(),
                5,
            )
            .unwrap();
            let obs = BrokerOrderObservation {
                request_id: original.request_id(),
                venue_order_id: format!("venue-{id}"),
                status: BrokerOrderStatus::New,
                lots_requested: 2,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 13.into(),
                order_date: Some(12.into()),
            };
            let report = reports::order_report(account, &original, &obs).unwrap();
            let mut order = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(terms.instrument)
                .client_order_id(original.client_order_id())
                .side(side)
                .quantity(report.quantity)
                .price(report.price.unwrap())
                .time_in_force(TimeInForce::Day)
                .build();
            order
                .apply(TestOrderEventStubs::submitted(&order, account))
                .unwrap();
            order
                .apply(TestOrderEventStubs::accepted(
                    &order,
                    account,
                    report.venue_order_id,
                ))
                .unwrap();
            let cmd = ModifyOrder::new(
                order.trader_id(),
                Some(client),
                order.strategy_id(),
                terms.instrument,
                order.client_order_id(),
                order.venue_order_id(),
                shrink.then(|| Quantity::from(1)),
                (!(shrink && commands.is_empty())).then(|| {
                    Price::from(if side == OrderSide::Buy {
                        "99.00"
                    } else {
                        "101.00"
                    })
                }),
                None,
                UUID4::new(),
                14.into(),
                None,
                None,
                None,
            );
            let marker = OrderPendingUpdate::new(
                cmd.trader_id,
                cmd.strategy_id,
                cmd.instrument_id,
                cmd.client_order_id,
                Some(account),
                UUID4::new(),
                cmd.ts_init,
                cmd.ts_init,
                false,
                cmd.venue_order_id,
                order.pending_update_quantity(cmd.quantity),
                Some(cmd.command_id),
            );
            order.apply(OrderEventAny::PendingUpdate(marker)).unwrap();
            cache.add_order(order, None, Some(client), false).unwrap();
            commands.push(cmd);
            reports.push(report);
            journal.admit_submit(original).unwrap();
            journal.observe(obs).unwrap();
        }

        let first = &commands[0];
        let second = &commands[1];
        let batch = BatchModifyOrders::new(
            first.trader_id,
            Some(client),
            first.strategy_id,
            terms.instrument,
            commands.clone(),
            UUID4::new(),
            first.ts_init,
            None,
            None,
            None,
        );
        crate::execution_client::validate_modify_batch(&batch).unwrap();
        let mut duplicate = batch.clone();
        duplicate.modifies[1].client_order_id = first.client_order_id;
        assert!(crate::execution_client::validate_modify_batch(&duplicate).is_err());
        let mut wrong = batch.clone();
        wrong.modifies[1].command_id = batch.command_id;
        assert!(crate::execution_client::validate_modify_batch(&wrong).is_err());
        let mut invalid = commands.clone();
        invalid[1].command_id = UUID4::new();
        assert!(Snapshot::capture(&cache, client, account, &invalid).is_err());
        assert!(Snapshot::capture(&cache, client, account, &commands[..1]).is_err());
        for qty in [0, 3] {
            let mut invalid = commands.clone();
            invalid[1].quantity = Some(Quantity::from(qty));
            assert!(Snapshot::capture(&cache, client, account, &invalid).is_err());
        }
        let snapshot = Snapshot::capture(&cache, client, account, &commands).unwrap();
        let group = &snapshot.group;
        let prepare = |changes: &[ModifyOrder]| {
            prepare_remaining(
                &journal,
                changes,
                group,
                &verified,
                &terms,
                14.into(),
                &scope,
            )
        };
        let mut wrong_price = commands.clone();
        wrong_price[1].quantity = None;
        wrong_price[1].price = Some(Price::from("100.00"));
        assert!(prepare(&wrong_price).is_err());
        let revised = prepare(&commands).unwrap();
        let check = |queued: &[ModifyOrder], held: i32| {
            verify_class_peers(
                &journal,
                first.trader_id,
                &revised,
                group,
                queued,
                (&reports, &[]),
                Decimal::from(held),
                None,
            )
        };
        assert!(check(&[], 4).is_err());
        assert!(check(&invalid[1..], 4).is_err());
        assert_eq!(check(&commands[1..], 2).is_ok(), side == OrderSide::Buy);
        assert_eq!(
            check(&commands[1..], 3).is_ok(),
            shrink || side == OrderSide::Buy
        );
        let lots = if shrink { 1 } else { 2 };
        assert_eq!(revised.lots(), lots);
        check(&commands[1..], 4).unwrap();
        let target = journal.request_for_client(first.client_order_id).unwrap();
        journal.admit_class_replace(target, revised).unwrap();
        assert!(!journal.proves_not_dispatched(first.command_id));
        assert!(journal.proves_not_dispatched(second.command_id));
        let mut old = journal.latest(target).unwrap().clone();
        old.status = BrokerOrderStatus::Cancelled;
        old.observed_at = 15.into();
        journal.observe(old).unwrap();
        journal
            .observe(BrokerOrderObservation {
                request_id: first.command_id,
                venue_order_id: "new".into(),
                status: BrokerOrderStatus::New,
                lots_requested: lots,
                lots_executed: 0,
                actual_commission: None,
                stages: vec![],
                observed_at: 17.into(),
                order_date: Some(16.into()),
            })
            .unwrap();
        journal.confirm_replace(first.command_id).unwrap();
        drop(journal);

        let journal = OrderJournal::reopen(&path, "account").unwrap();
        assert!(journal.modify_undispatched(
            second.client_order_id,
            second.venue_order_id.unwrap(),
            second.command_id
        ));
        let updates = retained_replacement_updates(&journal, first.command_id, &group[0]).unwrap();
        let [OrderEventAny::Updated(update)] = updates.as_slice() else {
            panic!("expected a single replacement")
        };
        let cache = Rc::new(RefCell::new(cache));
        let view = CacheView::new(cache.clone());
        let sync = AmendmentSync::default();
        let queue = |prior| {
            let (reply, receive) = tokio::sync::oneshot::channel();
            *sync.0.lock().unwrap() = Some(Pending {
                prior,
                remaining: commands[1..].to_vec(),
                reply,
            });
            receive
        };
        let mut receive = queue(*update);
        assert!(sync.answer(&view, client, account).unwrap());
        assert!(matches!(
            receive.try_recv(),
            Err(tokio::sync::oneshot::error::TryRecvError::Empty)
        ));
        cache.borrow_mut().update_order(&updates[0]).unwrap();
        assert!(sync.answer(&view, client, account).unwrap());
        assert!(!sync.answer(&view, client, account).unwrap());
        let next = receive.try_recv().unwrap().unwrap();
        let mut wrong = *update;
        wrong.event_id = UUID4::new();
        let mut bad = queue(wrong);
        assert!(sync.answer(&view, client, account).unwrap());
        assert!(bad.try_recv().unwrap().is_err());
        drop(queue(*update));
        assert!(!sync.answer(&view, client, account).unwrap());
        let revised = prepare_remaining(
            &journal,
            &commands[1..],
            &next.group,
            &verified,
            &terms,
            18.into(),
            &scope,
        )
        .unwrap();
        assert_eq!(revised.request_id(), second.command_id);
        assert_eq!(revised.lots(), lots);
        assert_eq!(next.group[1].venue_order_id(), update.venue_order_id);

        let mut peer = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(terms.instrument)
            .client_order_id(ClientOrderId::from("unconfirmed"))
            .side(side)
            .quantity(Quantity::from(1))
            .price(Price::from("100.00"))
            .time_in_force(TimeInForce::Day)
            .build();
        peer.apply(TestOrderEventStubs::submitted(&peer, account))
            .unwrap();
        cache
            .borrow_mut()
            .add_order(peer, None, Some(client), false)
            .unwrap();
        assert!(Snapshot::capture(&cache.borrow(), client, account, &commands[1..]).is_err());
    }
}

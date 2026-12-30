//! Derivative observation uses the same broker cut as the live client.

use nautilus_common::cache::OrderRef;
use nautilus_live::execution::reports::retain_order_status_reports;
use nautilus_model::{events::OrderInitialized, identifiers::StrategyId};

use super::*;
use crate::{
    execution_client::{TBankProductionExecutionConfig, TBankSandboxDerivativeRecoveryConfig},
    history_recovery::ReconciledSpotHistory,
    provider::DerivativeBatch,
};

#[derive(Clone, Copy)]
pub(crate) enum ObserverOrderQuery<'a> {
    Single(&'a GenerateOrderStatusReport),
    Batch(&'a GenerateOrderStatusReports),
}

impl ObserverOrderQuery<'_> {
    fn selects_cancellation(self, order: &OrderAny) -> bool {
        match self {
            Self::Single(cmd) => {
                cmd.instrument_id
                    .is_none_or(|id| id == order.instrument_id())
                    && cmd
                        .client_order_id
                        .is_none_or(|id| id == order.client_order_id())
                    && cmd
                        .venue_order_id
                        .is_none_or(|id| Some(id) == order.venue_order_id())
            }
            Self::Batch(cmd) => {
                !cmd.open_only
                    && cmd
                        .instrument_id
                        .is_none_or(|id| id == order.instrument_id())
                    && cmd.start.is_none_or(|start| start <= order.ts_last())
                    && cmd.end.is_none_or(|end| order.ts_last() <= end)
            }
        }
    }
}

// A later broker trade has no trusted local request. The execution
// engine can route a report by venue ID alone, including historical aliases.
fn verify_external_routes(
    cache: &Cache,
    routes: impl Iterator<Item = (Option<ClientOrderId>, VenueOrderId)>,
) -> anyhow::Result<()> {
    for (request, venue) in routes {
        if let Some(mapped) = cache.client_order_id(&venue) {
            anyhow::ensure!(
                request.as_ref() == Some(mapped) && cache.venue_order_id(mapped) == Some(&venue),
                "observer report conflicts with native venue route"
            );
        } else if let Some(id) = request {
            anyhow::ensure!(
                cache.venue_order_id(&id).is_none() && !cache.order_exists(&id),
                "observer report conflicts with native request"
            );
        }
    }
    Ok(())
}

// Matching indexes alone do not prove that the cached order belongs to
// this observer. Read the owner and the order under the same cache borrow.
struct ObserverRoutes<'a> {
    cache: &'a Cache,
    client: ClientId,
    trader: TraderId,
    account: AccountId,
}

impl ObserverRoutes<'_> {
    fn resolve(
        &self,
        account: AccountId,
        request: Option<ClientOrderId>,
        venue: VenueOrderId,
    ) -> anyhow::Result<Option<OrderRef<'_>>> {
        anyhow::ensure!(account == self.account, "foreign observer report account");
        verify_external_routes(self.cache, std::iter::once((request, venue)))?;
        let Some(id) = request else {
            return Ok(None);
        };
        let owner = self.cache.client_id(&id);
        if self.cache.client_order_id(&venue).is_none() {
            anyhow::ensure!(owner.is_none(), "observer request already owned");
            return Ok(None);
        }
        let order = self.cache.try_order_ref(&id)?;
        anyhow::ensure!(
            owner == Some(&self.client)
                && order.trader_id() == self.trader
                && order.account_id() == Some(account)
                && order.client_order_id() == id
                && order.venue_order_id() == Some(venue)
                && order.init_event().reconciliation,
            "observer route differs from native order ownership"
        );
        Ok(Some(order))
    }

    fn verify_orders(&self, reports: &[OrderStatusReport]) -> anyhow::Result<()> {
        for report in reports {
            if let Some(order) = self.resolve(
                report.account_id,
                report.client_order_id,
                report.venue_order_id,
            )? {
                crate::recovery::verify_order_report_identity(&order, self.trader, report)?;
                anyhow::ensure!(
                    !order.is_closed()
                        || (order.status() == report.order_status
                            && order.filled_qty() == report.filled_qty),
                    "terminal observer order differs from cache"
                );
            }
        }
        Ok(())
    }

    fn verify_fills(&self, fills: &[FillReport]) -> anyhow::Result<()> {
        for fill in fills {
            if let Some(order) =
                self.resolve(fill.account_id, fill.client_order_id, fill.venue_order_id)?
            {
                anyhow::ensure!(
                    order.instrument_id() == fill.instrument_id
                        && order.order_side() == fill.order_side
                        && fill.last_qty <= order.quantity(),
                    "observer fill differs from native order"
                );

                // A fill query can cover only a time slice. Compare each returned
                // trade without requiring unrelated cached trades in that slice.
                let mut matched = false;

                for event in order.events_ref() {
                    match event {
                        OrderEventAny::Filled(actual) if actual.trade_id == fill.trade_id => {
                            anyhow::ensure!(!matched, "duplicate native observer trade");
                            crate::recovery::verify_active_fill(
                                actual,
                                &crate::class_recovery::fact(fill),
                            )?;
                            matched = true;
                        }
                        OrderEventAny::FillVoided(_) => {
                            anyhow::bail!("observer fill correction requires recovery")
                        }
                        _ => {}
                    }
                }
                anyhow::ensure!(
                    matched || !order.is_closed(),
                    "unrecognized trade on closed observer order"
                );
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq)]
struct ObserverEvidence {
    limits: crate::provider::ReconciledDays,
    cancellations: HashMap<ClientOrderId, UnixNanos>,
}

impl ObserverEvidence {
    fn restore_times(&self, reports: &mut [OrderStatusReport]) -> anyhow::Result<()> {
        let mut missing = self.cancellations.clone();

        for report in reports {
            let Some(id) = report.client_order_id else {
                continue;
            };

            if let Some(at) = self.cancellations.get(&id) {
                anyhow::ensure!(
                    report.order_status == OrderStatus::Canceled
                        && report.filled_qty.is_zero()
                        && report.ts_accepted <= *at
                        && *at <= report.ts_init
                        && missing.remove(&id).is_some(),
                    "broker disagrees with retained DAY cancellation"
                );
                report.ts_last = *at;
            }
        }
        anyhow::ensure!(missing.is_empty(), "missing DAY cancellation evidence");
        Ok(())
    }
}

// Keep the debit of the new leg separate from working orders. A burst
// charges each command once, even if a previous command is still working.
#[derive(Default)]
struct DayFunding {
    margins: HashMap<InstrumentId, Decimal>,
    held_margin: Decimal,
    projected: HashMap<InstrumentId, (i64, i64)>,
    working: Decimal,
    fees: Decimal,
}

#[derive(Clone, Copy)]
enum DayAction {
    Purchase { tail_debit: Decimal },
    Replace,
}

impl DayFunding {
    async fn price_purchase(
        &self,
        client: &TBankClient,
        order: &PreparedOrder,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
        executed: i64,
    ) -> anyhow::Result<(Decimal, Decimal)> {
        anyhow::ensure!(
            order.matches_listing(item)
                && order.terms_id() == terms.id
                && (0..order.lots()).contains(&executed),
            "working derivative terms changed"
        );
        let lots = order.lots() - executed;
        let margin = self.margins.get(&order.instrument()).copied();
        let base = remaining_cash_requirement(order, item, terms, executed, margin)?;
        let (debit, fee) = match item.manifest.family {
            InstrumentFamily::Future => {
                let (extra, fee) = client
                    .sandbox_futures_surcharge(order, lots, terms, margin)
                    .await?;
                (
                    base.checked_add(extra)
                        .context("derivative margin overflow")?,
                    fee,
                )
            }
            InstrumentFamily::Option => {
                let quote = client
                    .estimate_option_premium(order, lots, item, terms)
                    .await?;
                let fee = quote.commission.as_decimal();
                anyhow::ensure!(
                    fee <= crate::risk::sandbox_commission_allowance(
                        quote.broker_premium.as_decimal()
                    )?,
                    "option commission exceeds sandbox allowance"
                );
                (base, fee)
            }
            _ => anyhow::bail!("non-derivative DAY purchase"),
        };
        Ok((debit, fee))
    }

    fn reserve_futures(
        &mut self,
        item: &VerifiedInstrument,
        held: Decimal,
        purchasing: bool,
        (buy, sell): (Decimal, Decimal),
    ) -> anyhow::Result<()> {
        let lot = Decimal::from(item.manifest.mapping.lot_size);
        let short = held < Decimal::ZERO;
        let per_lot = if short { sell } else { buy };
        anyhow::ensure!(
            item.manifest.family == InstrumentFamily::Future
                && !(short && purchasing)
                && lot > Decimal::ZERO
                && held.checked_rem(lot) == Some(Decimal::ZERO)
                && per_lot > Decimal::ZERO,
            "invalid DAY futures inventory or margin"
        );
        self.held_margin = held
            .abs()
            .checked_div(lot)
            .and_then(|lots| lots.checked_mul(per_lot))
            .and_then(|amount| self.held_margin.checked_add(amount))
            .context("held derivative margin overflow")?;
        Ok(())
    }

    fn add(
        &mut self,
        risk: &crate::production_risk::ProductionDerivativeRisk,
        order: &PreparedOrder,
        held: Decimal,
        executed: i64,
        debit: Decimal,
        fee: Decimal,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            order.instruction() == OrderInstruction::LimitDay
                && order.side() == OrderSide::Buy
                && order.short_strategy.is_none()
                && order.reduction.is_none()
                && (0..order.lots()).contains(&executed)
                && held.is_integer()
                && held >= Decimal::ZERO
                && debit >= fee
                && fee >= Decimal::ZERO,
            "invalid sandbox derivative DAY purchase"
        );
        let held = i64::try_from(held)?;
        let position = self
            .projected
            .entry(order.instrument())
            .or_insert((held, held));
        anyhow::ensure!(position.0 == held, "derivative position changed");
        position.1 = position
            .1
            .checked_add(order.native_units(order.lots() - executed)?)
            .context("derivative DAY position overflow")?;
        risk.check_position(
            order.instrument(),
            u64::try_from(order.native_units(order.lots())?)?,
            position.1,
        )?;
        self.fees = self
            .fees
            .checked_add(fee)
            .context("derivative DAY fee overflow")?;
        self.working = self
            .working
            .checked_add(debit)
            .context("derivative DAY debit overflow")?;
        Ok(())
    }

    fn budget(
        &self,
        wallet: &AccountBalance,
        guarantee: Decimal,
        debit: Decimal,
        action: DayAction,
        lots: i64,
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<ClassBudget> {
        let aggregate = wallet
            .total
            .as_decimal()
            .checked_sub(self.held_margin.max(guarantee))
            .and_then(|cash| cash.checked_sub(self.working))
            .context("derivative DAY aggregate overflow")?;
        let (tail_debit, proposed, remaining) = match action {
            DayAction::Purchase { tail_debit } => {
                let proposed = debit
                    .checked_add(tail_debit)
                    .context("derivative list debit overflow")?;
                let free = wallet
                    .free
                    .as_decimal()
                    .checked_sub(proposed)
                    .context("derivative DAY cash overflow")?;
                (tail_debit, proposed, aggregate.min(free))
            }
            // Free cash still excludes the old order. The aggregate already
            // reserves every peer, the revised limit and held collateral.
            DayAction::Replace => (Decimal::ZERO, debit, aggregate),
        };
        anyhow::ensure!(
            wallet.currency == Currency::RUB()
                && guarantee >= Decimal::ZERO
                && debit > Decimal::ZERO
                && tail_debit >= Decimal::ZERO
                && self.working >= proposed
                && self.working
                    <= Decimal::try_from_i128_with_scale(risk.max_batch_debit_rub_nanos, 9)?
                && remaining >= Decimal::try_from_i128_with_scale(risk.min_free_rub_nanos, 9)?,
            "insufficient sandbox derivative DAY budget"
        );
        Ok(ClassBudget {
            tail_debit,
            lots,
            debit,
            remaining,
        })
    }
}

impl ClassScope {
    async fn day_inventory(
        &self,
        client: &TBankClient,
        cut: &ClassCut,
        purchases: HashSet<InstrumentId>,
    ) -> anyhow::Result<DayFunding> {
        let mut funding = DayFunding::default();

        for item in self.instruments() {
            let id = item.manifest.mapping.instrument;
            let held = scoped_units(self, cut, item)?;
            let purchasing = purchases.contains(&id);
            if item.manifest.family == InstrumentFamily::Future && (!held.is_zero() || purchasing) {
                let margin = live_instruments::futures_margin(client, item).await?;
                funding.reserve_futures(item, held, purchasing, margin)?;
                if purchasing {
                    funding.margins.insert(id, margin.0);
                }
            } else {
                anyhow::ensure!(held >= Decimal::ZERO, "short option inventory");
            }
        }

        Ok(funding)
    }

    pub(super) async fn day_funding(
        &self,
        client: &TBankClient,
        owner: &SandboxOrderClient,
        (proposed, tail): (&PreparedOrder, &[PreparedOrder]),
        cut: &ClassCut,
        strategy: StrategyId,
        replacing: Option<UUID4>,
    ) -> anyhow::Result<(ClassBudget, Decimal, Option<DerivativeFunding>)> {
        let risk = owner
            .derivative_risk
            .as_ref()
            .context("missing derivative DAY profile")?;
        let observations = cut
            .sandbox_risk
            .as_deref()
            .context("missing derivative risk observations")?;
        let [wallet] = cut.balances.as_slice() else {
            anyhow::bail!("expected one sandbox derivative wallet");
        };

        if let Some(target) = replacing {
            owner
                .journal()
                .verify_derivative_replacement_group(target, proposed)?;
        }
        let mut purchases = Vec::new();
        let pending = owner.journal().pending();
        let reserved = if pending.is_empty() {
            Decimal::ZERO
        } else {
            Decimal::try_from_i128_with_scale(observations.after.derivative_order_block()?, 9)?
        };

        for request in pending {
            owner.journal().verify_class_peer(request)?;
            let order = owner
                .journal()
                .order(request)
                .context("missing working contract")?;
            let filled = owner
                .journal()
                .latest(request)
                .context("missing working contract state")?
                .lots_executed;
            anyhow::ensure!(
                owner.journal().derivative_day_owner(order)? == Some(strategy),
                "working derivative belongs to another strategy"
            );

            if Some(request) != replacing {
                purchases.push((order, filled));
            }
        }
        let guarantee = wallet
            .locked
            .as_decimal()
            .checked_sub(reserved)
            .filter(|value| *value >= Decimal::ZERO)
            .context("invalid derivative DAY split")?;
        let first = purchases.len();
        purchases.push((proposed, 0));
        purchases.extend(tail.iter().map(|order| (order, 0)));

        let mut funding = self
            .day_inventory(
                client,
                cut,
                purchases
                    .iter()
                    .map(|(order, _)| order.instrument())
                    .collect(),
            )
            .await?;

        let mut proposed_debit = Decimal::ZERO;

        let mut tail_debit = Decimal::ZERO;

        for (index, (order, executed)) in purchases.into_iter().enumerate() {
            let item = self.listing(order.instrument())?;
            let at = clock();
            let terms = self.book.resolve(order.instrument(), at, at)?;
            let (debit, fee) = funding
                .price_purchase(client, order, item, terms, executed)
                .await?;
            funding.add(
                risk,
                order,
                scoped_units(self, cut, item)?,
                executed,
                debit,
                fee,
            )?;

            if index == first {
                proposed_debit = debit;
            } else if index > first {
                tail_debit = tail_debit
                    .checked_add(debit)
                    .context("derivative list debit overflow")?;
            }
        }
        let action = if replacing.is_some() {
            DayAction::Replace
        } else {
            DayAction::Purchase { tail_debit }
        };
        let budget = funding.budget(
            wallet,
            guarantee,
            proposed_debit,
            action,
            proposed.lots(),
            risk,
        )?;
        let fees = Money::from_decimal_exact(funding.fees, Currency::RUB())?;
        let fees_nanos = crate::execution::money_nanos(fees)?;
        let &(held, projected) = funding
            .projected
            .get(&proposed.instrument())
            .context("missing DAY position projection")?;
        let adjusted_equity_nanos = risk.check_portfolio(
            self.instruments(),
            &[&observations.before, &observations.after],
            funding
                .projected
                .into_iter()
                .map(|(id, (held, projected))| (id, held, projected)),
            Some(&observations.deposits),
            fees_nanos,
            clock(),
        )?;
        let evidence = DerivativeFunding {
            held,
            projected,
            debit: funding.working,
            remaining: budget.remaining,
            queue_debit: Decimal::ZERO,
            adjusted_equity_nanos,
            fees_nanos,
        };
        Ok((budget, funding.fees, Some(evidence)))
    }
}

impl ClassExecutionClient {
    pub(crate) fn with_contract_long_only(
        mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.observes_production_derivative() && self.submission_disabled(),
            "expected production contract observer"
        );
        let profile = risk.profile.clone();
        self.owner()?
            .try_lock()?
            .enable_contract_long_only(risk, self.trader, &self.scope)?;
        self.derivative_cancel_profile = Some(profile);
        self.derivative_mode = DerivativeMode::DayAndIoc;
        self.contract_reductions = true;
        Ok(self)
    }

    pub(crate) fn with_contract_day_group(
        mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        max_orders: u32,
        reductions: bool,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.observes_production_derivative() && self.submission_disabled(),
            "expected production contract observer"
        );
        let profile = risk.profile.clone();
        self.owner()?.try_lock()?.enable_day_group(
            risk,
            self.trader,
            &self.scope,
            max_orders,
            reductions,
        )?;
        self.contract_reductions = reductions;
        self.derivative_cancel_profile = Some(profile);
        self.derivative_mode = DerivativeMode::Day;
        Ok(self)
    }

    pub(crate) fn with_contract_cycles(
        mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
        max_entries: u32,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.observes_production_derivative() && self.submission_disabled() && max_entries >= 2,
            "expected production contract observer and bounded opening count"
        );
        let profile = risk.profile.clone();
        self.owner()?.try_lock()?.enable_contract_cycles(
            risk,
            self.trader,
            &self.scope,
            max_entries,
        )?;
        self.derivative_cancel_profile = Some(profile);
        self.derivative_mode = DerivativeMode::DayAndIoc;
        self.contract_reductions = true;
        Ok(self)
    }

    pub(crate) fn with_contract_trigger_long_only(
        mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Self> {
        self.owner()?.try_lock()?.contract_triggers = ContractTriggers::Both;
        self.contract_triggers = ContractTriggers::Both;
        self.with_contract_long_only(risk)
    }

    pub(crate) fn with_contract_trigger_exit(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Self> {
        let mut client = self.with_contract_long_only(risk)?;
        client.owner()?.try_lock()?.contract_triggers = ContractTriggers::Exit;
        client.contract_triggers = ContractTriggers::Exit;
        Ok(client)
    }

    pub(crate) fn with_contract_trigger_purchase(
        self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Self> {
        let mut client = self.with_contract_purchase(risk)?;
        if !client.local_contracts.active() {
            client.owner()?.try_lock()?.contract_triggers = ContractTriggers::Purchase;
            client.contract_triggers = ContractTriggers::Purchase;
        }
        Ok(client)
    }

    pub(crate) fn with_contract_purchase(
        mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.observes_production_derivative() && self.submission_disabled(),
            "expected production contract observer"
        );

        if self.local_contracts.active() {
            // Restart with the same configuration must never grant a second opening.
            let day = {
                let owner = self.owner()?.try_lock()?;
                let journal = owner.journal();
                let request = journal.production_contract_request()?;
                let order = journal
                    .order(request)
                    .context("missing contract purchase")?;
                anyhow::ensure!(
                    order.instrument() == self.scope.instrument(),
                    "contract anchor changed"
                );
                order.instruction() == OrderInstruction::LimitDay
            };
            return if day {
                self.with_contract_cancellation(risk)
            } else {
                Ok(self)
            };
        }
        let profile = risk.profile.clone();
        self.owner()?
            .try_lock()?
            .enable_contract_purchase(risk, Arc::clone(&self.scope.book))?;
        self.derivative_cancel_profile = Some(profile);
        self.derivative_mode = DerivativeMode::DayAndIoc;
        Ok(self)
    }

    pub(crate) fn with_contract_cancellation(
        mut self,
        risk: crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            self.observes_production_derivative()
                && self.local_contracts.active()
                && self.submission_disabled(),
            "production contract cancellation requires a local recovery journal"
        );
        let profile = risk.profile.clone();
        self.owner()?.try_lock()?.enable_contract_cancellation(
            risk,
            Arc::clone(&self.scope.book),
            self.scope.max_age_ns,
        )?;
        self.derivative_cancel_profile = Some(profile);
        self.derivative_mode = DerivativeMode::CancelOnly;
        Ok(self)
    }

    pub(super) fn check_cancel_profile(
        profile: &crate::production_risk::ProductionCashRisk,
        commands: &[CancelOrder],
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            commands
                .iter()
                .all(|cmd| cmd.strategy_id == profile.strategy_id
                    && profile.limits.contains_key(&cmd.instrument_id)
                    && cmd.venue_order_id.is_some()),
            "cancellation requires an authorized contract, strategy and venue"
        );
        Ok(())
    }
}

impl ClassScope {
    pub(super) fn validate_derivative_cancels(
        &self,
        owner: &SandboxOrderClient,
        snapshots: &HashMap<ClientOrderId, OrderAny>,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        for (&client, cached) in snapshots {
            let request = owner.retained_request(Some(client), cached.venue_order_id())?;
            let order = owner
                .journal()
                .order(request)
                .context("missing retained derivative order")?;
            let journal = owner.journal();
            if owner.environment() == Environment::Production {
                // Read-only recovery verifies the original authority without
                // renewing it. Only a working remainder needs today's grant.
                let retained = journal.cancel_intent_at(request);
                let state = journal.latest(request).context("missing contract state")?;
                anyhow::ensure!(
                    state.observed_at <= at,
                    "contract observation is in the future"
                );
                let authority = if let Some(sent_at) = retained {
                    anyhow::ensure!(sent_at <= at, "cancellation predates retained intent");
                    sent_at
                } else if state.status.is_terminal() {
                    order.prepared_at()
                } else {
                    at
                };
                owner.verify_cancel_authority(request, authority)?;
                let report = reports::order_report(owner.account_id()?, order, state)?;

                // A fill can reach the journal before the cache thread. Even a
                // read-only retry must agree with the recorded trades before
                // another member of this batch can be sent.
                anyhow::ensure!(
                    !cached.is_closed() && cached.venue_order_id() == Some(report.venue_order_id),
                    "production cancellation requires a matching open native order"
                );
                let facts = journal.contract_group_facts(request)?;
                verify_contract_query_prefix(cached, &report, &facts)?;
            }
            let intent = journal.submission_intent(request)?;
            let authorized = if let Some(event) = intent.release_submission() {
                if journal.is_production_contract(request) {
                    anyhow::ensure!(
                        journal.production_contract_request()? == request
                            && intent.contract_submission() == Some(event),
                        "unexpected contract trigger cancellation"
                    );
                } else {
                    journal.verify_class_reservation(request)?;
                }
                crate::recovery::verify_retained_release(intent, cached, event)?;
                event.strategy_id == cached.strategy_id()
                    && event.trader_id == cached.trader_id()
                    && Some(event.account_id) == cached.account_id()
            } else {
                journal.derivative_day_owner(order)? == Some(cached.strategy_id())
                    && intent.retained_event(cached)?.is_some()
            };
            anyhow::ensure!(
                order.instrument() == cached.instrument_id()
                    && order.matches_listing(self.listing(cached.instrument_id())?)
                    && order.instruction() == OrderInstruction::LimitDay
                    && order.native_price() == cached.price().map(|price| price.as_decimal())
                    && Decimal::from(order.native_units(order.lots())?)
                        == cached.quantity().as_decimal()
                    && authorized,
                "cancellation requires the original admitted DAY order"
            );
        }
        Ok(())
    }

    // Pricing precedes the full broker history read. Never promote a closed
    // session to tradable or give an earlier quote a newer timestamp.
    fn confirm_preview(
        &self,
        preview: &mut crate::provider::DerivativeOrderPreview,
        instruction: OrderInstruction,
        status: &crate::market::TradingStatus,
        access: &crate::accounts::AccountAccess,
        opened: UnixNanos,
        confirmation: crate::accounts::ObservationWindow,
    ) -> anyhow::Result<()> {
        let end = confirmation.received_at;
        let id = preview.instrument_id;
        let item = self.listing(id)?;
        access
            .window
            .validate(end, self.max_age_ns, self.max_age_ns)?;
        item.require_derivative_window(end)?;
        anyhow::ensure!(
            access.full_access
                && access.opened_at == Some(opened)
                && Environment::Production.account_id(&access.account)? == preview.account_id
                && preview.observed_at <= item.observed_at
                && item.observed_at <= confirmation.started_at
                && confirmation.started_at <= status.observed_at
                && status.observed_at <= access.window.started_at
                && status.instrument == id
                && self
                    .book
                    .resolve(id, preview.observed_at, preview.observed_at)?
                    .id
                    == item.terms_id
                && self.book.resolve(id, end, end)?.id == item.terms_id,
            "derivative preview account, status or terms changed during reconciliation"
        );
        preview.exchange_limit_orders &= status.require_exchange_order(instruction).is_ok();
        Ok(())
    }

    pub(crate) fn derivative_provider(
        &self,
    ) -> anyhow::Result<crate::provider::TBankInstrumentUniverse> {
        let provider = crate::provider::TBankInstrumentUniverse::new(
            self.instruments()
                .iter()
                .map(|item| item.manifest.clone())
                .collect(),
            Arc::clone(&self.book),
        )?;
        provider.retain_live_details(self.instruments())?;
        Ok(provider)
    }
}

// Select historical operations before reading the account. Live queries
// can carry the same selection through the working collateral checks.
struct ObserverSelection<'a> {
    ids: HashSet<&'a str>,
    batch: Option<(&'a GenerateOrderStatusReports, UnixNanos)>,
}

impl<'a> ObserverSelection<'a> {
    fn new(
        scope: &ClassScope,
        owner: &'a SandboxOrderClient,
        query: ObserverOrderQuery<'a>,
    ) -> anyhow::Result<Self> {
        let journal = owner.journal();
        scope.check_derivative_journal(journal)?;
        journal
            .rest_spot_baseline()
            .context("verified opening history missing")?;

        match query {
            ObserverOrderQuery::Single(cmd) => {
                let (execution, _) = journal
                    .opening_order(cmd)?
                    .context("order not in verified opening history")?;
                Ok(Self {
                    ids: HashSet::from([execution.operation_id.as_str()]),
                    batch: None,
                })
            }
            ObserverOrderQuery::Batch(cmd) => {
                if let Some(id) = cmd.instrument_id {
                    scope.listing(id)?;
                }
                let (at, ids) = journal.opening_order_scope(cmd)?;
                Ok(Self {
                    ids,
                    batch: Some((cmd, at)),
                })
            }
        }
    }

    fn finish(
        &self,
        mut history: Vec<OrderStatusReport>,
        current: Vec<OrderStatusReport>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        anyhow::ensure!(
            history.len() == self.ids.len(),
            "incomplete opening order reports"
        );

        if let Some((cmd, at)) = self.batch {
            for report in &mut history {
                anyhow::ensure!(
                    report.ts_accepted <= at && at <= report.ts_init,
                    "invalid opening observation interval"
                );
                report.ts_last = at;
            }
            // The account check covers every contract. Restrict its output
            // only after verification, preserving current observation times.
            history.extend(current);
            history.retain(|row| cmd.instrument_id.is_none_or(|id| id == row.instrument_id));
            retain_order_status_reports(&mut history, cmd);
            history.sort_unstable_by_key(|row| {
                (row.ts_accepted, row.instrument_id, row.venue_order_id)
            });
        }
        Ok(history)
    }

    // Historical queries must never establish a baseline or advance the observer ledger.
    async fn quiet_reports(
        &self,
        scope: &ClassScope,
        owner: &SandboxOrderClient,
        retained: Option<&AccountState>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        if self.ids.is_empty() {
            return Ok(Vec::new());
        }
        let prior = owner
            .journal()
            .rest_spot_baseline()
            .context("verified opening history missing")?;
        let (client, _) = owner.private_transport();
        let mut scope = scope.clone();
        scope.refresh_reconciliation_listings(&client).await?;
        let (current, cut, reports) = scope
            .verified_observer_opening(&client, owner, &self.ids)
            .await?;

        if let Some(state) = retained {
            cut.verify_evidence(state)?;
        }
        prior.verify_observer_refresh(&current)?;
        Ok(reports)
    }
}

impl ClassScope {
    async fn quiet_derivative_order(
        &self,
        owner: &SandboxOrderClient,
        cmd: &GenerateOrderStatusReport,
        retained: Option<&AccountState>,
    ) -> anyhow::Result<OrderStatusReport> {
        let venue = match owner.journal().opening_order(cmd)? {
            Some((_, order)) => order.venue_order_id,
            None if cmd.client_order_id.is_some() => {
                let prior = owner
                    .journal()
                    .rest_spot_baseline()
                    .context("verified derivative opening required")?;
                let (scope, current, _) = self.observer_report_snapshot(owner, retained).await?;
                return prior.subsequent_order_by_request(
                    &current,
                    scope.instruments(),
                    owner.account_id()?,
                    cmd,
                );
            }
            None => cmd
                .venue_order_id
                .context("missing derivative venue order ID")?,
        };
        let batch = GenerateOrderStatusReports::new(
            cmd.command_id,
            cmd.ts_init,
            false,
            cmd.instrument_id,
            None,
            None,
            None,
            None,
            None,
        );
        let mut reports = self
            .quiet_derivative_orders(owner, &batch, true, Some(venue), retained, Vec::new())
            .await?;
        anyhow::ensure!(
            reports.len() == 1 && reports[0].venue_order_id == venue,
            "missing or ambiguous derivative execution order"
        );
        Ok(reports.remove(0))
    }

    async fn quiet_derivative_orders(
        &self,
        owner: &SandboxOrderClient,
        cmd: &GenerateOrderStatusReports,
        include_opening: bool,
        venue: Option<VenueOrderId>,
        retained: Option<&AccountState>,
        mut cancellations: Vec<OrderStatusReport>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let mut selected = ObserverSelection::new(self, owner, ObserverOrderQuery::Batch(cmd))?;
        let prior = owner
            .journal()
            .rest_spot_baseline()
            .context("missing verified opening")?;
        selected.ids.retain(|id| {
            include_opening
                && venue.is_none_or(|target| {
                    prior
                        .orders
                        .get(*id)
                        .is_some_and(|order| order.venue_order_id == target)
                })
        });
        let (client, _) = owner.private_transport();
        let mut scope = self.clone();
        scope.refresh_reconciliation_listings(&client).await?;
        let (current, cut, opening) = scope
            .verified_observer_opening(&client, owner, &selected.ids)
            .await?;

        if let Some(state) = retained {
            cut.verify_evidence(state)?;
        }
        current.verify_observer_cancellations(&cancellations)?;
        cancellations.extend(prior.subsequent_order_reports(
            &current,
            scope.instruments(),
            owner.account_id()?,
            cmd,
            venue,
        )?);
        selected.finish(opening, cancellations)
    }

    async fn observer_report_snapshot(
        &self,
        owner: &SandboxOrderClient,
        retained: Option<&AccountState>,
    ) -> anyhow::Result<(Self, ReconciledSpotHistory, ClassCut)> {
        let (client, _) = owner.private_transport();
        let mut scope = self.clone();
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(async {
                scope.refresh_reconciliation_listings(&client).await?;
                let (current, cut, _) = scope
                    .verified_observer_opening(&client, owner, &HashSet::new())
                    .await?;

                if let Some(state) = retained {
                    cut.verify_evidence(state)?;
                }
                Ok((scope, current, cut))
            }),
        )
        .await
        .context("derivative account observation timed out")?
    }

    pub(super) async fn observer_position_reports(
        &self,
        owner: &SandboxOrderClient,
        cmd: &GeneratePositionStatusReports,
        retained: Option<&AccountState>,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        reports::validate_position_query(cmd, self.instruments())?;
        let prior = owner
            .journal()
            .rest_spot_baseline()
            .context("verified opening history missing")?;
        let (scope, current, cut) = self.observer_report_snapshot(owner, retained).await?;
        prior.verify_observer_positions(&current, &cut)?;
        scope.position_reports(owner.account_id()?, &cut, cmd.instrument_id)
    }

    async fn observer_fill_reports(
        &self,
        owner: &SandboxOrderClient,
        cmd: &GenerateFillReports,
        include_opening: bool,
        retained: Option<&AccountState>,
    ) -> anyhow::Result<Vec<FillReport>> {
        reports::validate_fill_query(cmd, self.instruments())?;
        let prior = owner
            .journal()
            .rest_spot_baseline()
            .context("verified derivative opening required")?;
        let (_, current, cut) = self.observer_report_snapshot(owner, retained).await?;
        reports::validate_class_fill_identity(cmd, &cut.orders, &cut.opening, &cut.facts)?;
        let facts = prior.observer_fill_facts(&current, cut.opening, include_opening)?;
        reports::selected_fills(cmd, owner.account_id()?, facts)
    }

    pub(super) fn check_retained_derivative(
        &self,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<()> {
        journal.require_consistent_executions()?;
        anyhow::ensure!(
            self.is_derivative()
                && journal.rest_spot_baseline().is_some()
                && journal.pending().is_empty(),
            "derivative recovery requires an established account without working orders"
        );
        self.check_class_journal(journal)?;
        let mut filled = false;

        for request in journal.requests() {
            let order = journal
                .order(request)
                .context("missing derivative intent")?;
            let state = journal
                .latest(request)
                .context("missing derivative order state")?;
            anyhow::ensure!(
                order.terms_id() == self.listing(order.instrument())?.terms_id
                    && state.status.is_terminal(),
                "derivative recovery requires matching terminal orders"
            );
            filled |= state.lots_executed > 0;
        }
        anyhow::ensure!(filled, "derivative recovery requires a retained fill");

        Ok(())
    }
}

impl TBankSandboxDerivativeRecoveryConfig {
    /// Reconcile a retained derivative with the node stopped, even after delisting.
    /// Uses the original reference and terminal journal. Confirmed settlements may
    /// be appended. No trading commands or current margin rates are requested.
    ///
    /// # Errors
    /// Returns an error if the baseline is missing, orders are active or evidence conflicts.
    pub async fn refresh_derivative_state(
        &self,
        client_id: ClientId,
    ) -> anyhow::Result<(AccountState, ExecutionMassStatus)> {
        self.0.derivative_state(client_id, true).await
    }
}

impl ClassBudget {
    // Each estimate uses the original wallet. Subtract earlier debits from
    // this leg's ceiling and carry forward any tighter collateral constraint.
    fn reserve_preview(&self, spent: &mut Decimal, free: &mut Decimal) -> anyhow::Result<Money> {
        let remaining = free
            .checked_sub(self.debit)
            .zip(self.remaining.checked_sub(*spent))
            .map(|(wallet, ceiling)| wallet.min(ceiling))
            .filter(|value| *value >= Decimal::ZERO && self.debit >= Decimal::ZERO)
            .context("insufficient sandbox derivative cash")?;
        let amount = Money::from_decimal_exact(remaining, Currency::RUB())?;
        *spent = spent
            .checked_add(self.debit)
            .context("derivative debit overflow")?;
        *free = remaining;
        Ok(amount)
    }
}

impl TBankSandboxExecutionConfig {
    /// Reconcile current sandbox futures and options with the node stopped.
    ///
    /// An empty journal requires a flat, funded account without orders or stops.
    /// Multi-contract recovery accepts independent, unfilled DAY buys on flat accounts.
    /// Recovery can append verified observations and settlements but never sends a trading command.
    ///
    /// # Errors
    /// Returns an error if the listing, account, journal or broker evidence conflicts.
    pub async fn refresh_derivative_state(
        &self,
        client_id: ClientId,
    ) -> anyhow::Result<(AccountState, ExecutionMassStatus)> {
        self.derivative_state(client_id, false).await
    }

    fn derivative_owner(&self) -> anyhow::Result<(ClassScope, SandboxOrderClient)> {
        let config = &self.reconciliation;
        let scope = ClassScope::configured(config, &self.terms, self.max_age_ns)?;
        anyhow::ensure!(
            scope.is_derivative(),
            "expected one sandbox derivative or a portfolio of contracts"
        );
        let owner = SandboxOrderClient::reopen_class(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
            Arc::clone(&scope.book),
        )?;
        Ok((scope, owner))
    }

    pub(crate) async fn preview_profiled_derivatives(
        &self,
        strategy: StrategyId,
        day_purchases: bool,
        batch: &DerivativeBatch<'_>,
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        let requests = batch.requests.as_ref();
        let config = &self.reconciliation;
        let account = &config.broker_account;
        risk.validate(account, strategy, &config.instruments, clock())?;
        let (mut scope, mut owner) = self.derivative_owner()?;
        owner.derivative_risk = Some(risk.clone());
        let journal = owner.journal();
        journal.require_consistent_executions()?;
        scope.check_class_journal(journal)?;
        batch.check_journal(journal)?;
        let opened = journal
            .rest_spot_baseline()
            .context("verified derivative opening required")?
            .opened_at;
        anyhow::ensure!(
            journal.pending().is_empty(),
            "working sandbox derivative orders"
        );
        let mut plan = batch.plan(|id| Ok(&scope.listing(id)?.manifest))?;
        let client = owner.private_transport().0;
        let age = scope.max_age_ns;
        tokio::time::timeout(
            Duration::from_nanos(age),
            Box::pin(async {
                let first = owner.account_access().await?;
                anyhow::ensure!(
                    first.full_access && first.opened_at == Some(opened),
                    "sandbox derivative account changed"
                );
                scope.refresh_reconciliation_listings(&client).await?;
                client.require_quiet_derivative_account(account).await?;
                let account_id = owner.account_id()?;
                let mut cut = scope
                    .reconcile(&client, &mut owner, account_id, ClassRefresh::Full)
                    .await?;
                let observations = cut
                    .sandbox_risk
                    .as_deref()
                    .context("missing derivative risk observations")?;
                let left = client.account_withdrawal(account).await?;
                let balance = observations.after.derivative_balance(
                    scope.instruments(),
                    &left,
                    clock(),
                    age,
                )?;
                anyhow::ensure!(
                    cut.balances.as_slice() == [balance]
                        && cut.local_units == cut.units
                        && owner.journal().pending().is_empty(),
                    "sandbox derivative journal and wallet disagree"
                );
                let mut estimates = Vec::new();
                let mut spent = Decimal::ZERO;
                let mut free = balance.free.as_decimal();

                let mut day = if day_purchases {
                    let ids = requests
                        .iter()
                        .map(|request| request.instrument_id)
                        .collect();
                    Some(scope.day_inventory(&client, &cut, ids).await?)
                } else {
                    None
                };

                for (index, request) in requests.iter().enumerate() {
                    let item = scope.listing(request.instrument_id)?;
                    cut.units = scoped_units(&scope, &cut, item)?;
                    cut.local_units = cut.units;
                    let mut selected = scope.select(request.instrument_id)?;
                    selected.max_short_lots = risk.short_lots(item);
                    let at = clock();
                    item.require_derivative_window(at)?;
                    let terms = scope.book.resolve(request.instrument_id, at, at)?;
                    anyhow::ensure!(
                        cut.local_units.is_integer(),
                        "fractional derivative holding"
                    );
                    let mut order = batch.prepare(
                        index,
                        account,
                        item,
                        terms,
                        i64::try_from(cut.local_units)?,
                        (at, age),
                    )?;
                    mark_futures_short(&mut order, item, &selected, &cut, strategy)?;
                    let max_lots = crate::risk::priced_capacity(&client, &order, terms).await?;
                    let (budget, fee, remaining_cash) = if let Some(funding) = &mut day {
                        let (debit, fee) = funding
                            .price_purchase(&client, &order, item, terms, 0)
                            .await?;
                        funding.add(risk, &order, cut.local_units, 0, debit, fee)?;
                        // The DAY budget already includes every preceding purchase.
                        let budget = funding.budget(
                            &balance,
                            balance.locked.as_decimal(),
                            debit,
                            DayAction::Purchase {
                                tail_debit: Decimal::ZERO,
                            },
                            order.lots(),
                            risk,
                        )?;
                        let remaining =
                            Money::from_decimal_exact(budget.remaining, Currency::RUB())?;
                        (budget, fee, remaining)
                    } else {
                        let (budget, fee, _) = verify_class_funding(
                            &client,
                            (&order, &[]),
                            item,
                            &cut,
                            &selected,
                            terms,
                            (&owner, strategy, None),
                        )
                        .await?;
                        let remaining = budget.reserve_preview(&mut spent, &mut free)?;
                        (budget, fee, remaining)
                    };
                    let (held, projected) = budget.positions(&order, cut.local_units)?;
                    let (position_units, projected_units) =
                        plan.project(request, held, projected, max_lots)?;
                    let commission = Money::from_decimal_exact(fee, Currency::RUB())?;
                    estimates.push((
                        terms.id.clone(),
                        crate::provider::DerivativeOrderPreview {
                            account_id,
                            instrument_id: request.instrument_id,
                            side: request.side,
                            lots: request.lots,
                            max_lots,
                            position_units,
                            projected_units,
                            commission,
                            required_cash: Money::from_decimal_exact(
                                budget.debit,
                                Currency::RUB(),
                            )?,
                            remaining_cash,
                            exchange_limit_orders: false,
                            observed_at: at,
                        },
                    ));
                }
                let priced_at = clock();
                let after = scope
                    .sandbox_inventory(&client, account, &WorkingReservations::default())
                    .await?;
                let right = client.account_withdrawal(account).await?;
                client.require_quiet_derivative_account(account).await?;
                plan.verify_mappings(|id| Ok(&scope.listing(id)?.manifest.mapping))?;
                let statuses = plan
                    .confirm_statuses(
                        &client,
                        scope.instruments(),
                        &scope.book,
                        right.window.received_at,
                    )
                    .await?;
                let last = owner.account_access().await?;
                let end = clock();
                first.window.validate(end, age, age)?;
                last.window.validate(end, age, age)?;
                cut.require_fresh(end, age)?;
                observations
                    .after
                    .verify_convergence(&after, end, age, age)?;
                anyhow::ensure!(
                    last.full_access
                        && last.opened_at == Some(opened)
                        && left.window.received_at <= priced_at
                        && priced_at <= after.positions_window.started_at
                        && after.derivative_balance(scope.instruments(), &right, end, age)?
                            == balance,
                    "sandbox derivative account or chronology changed"
                );
                let mut previews = Vec::new();

                for (terms_id, mut preview) in estimates {
                    let id = preview.instrument_id;
                    let status = statuses
                        .get(&id)
                        .context("missing sandbox derivative status")?;
                    scope.listing(id)?.require_derivative_window(end)?;
                    anyhow::ensure!(
                        status.instrument == id
                            && status.observed_at >= right.window.received_at
                            && status.observed_at <= last.window.started_at
                            && scope.book.resolve(id, end, end)?.id == terms_id,
                        "sandbox derivative status or terms changed"
                    );
                    preview.exchange_limit_orders =
                        status.require_exchange_order(batch.instruction()).is_ok();
                    preview.observed_at = end;
                    previews.push(preview);
                }
                let fees = risk.check_batch(&previews)?;
                risk.check_portfolio(
                    scope.instruments(),
                    &[&observations.before, &observations.after, &after],
                    plan.projections(),
                    Some(&observations.deposits),
                    fees,
                    end,
                )?;
                Ok(previews)
            }),
        )
        .await
        .context("sandbox derivative profile preview timed out")?
    }

    async fn derivative_state(
        &self,
        client_id: ClientId,
        retained: bool,
    ) -> anyhow::Result<(AccountState, ExecutionMassStatus)> {
        let config = &self.reconciliation;
        let (mut scope, mut owner) = self.derivative_owner()?;
        let journal = owner.journal();
        if retained {
            scope.check_retained_derivative(journal)?;
        } else {
            journal.require_consistent_executions()?;
            scope.check_class_journal(journal)?;
            anyhow::ensure!(
                journal.rest_spot_baseline().is_some() || journal.requests().is_empty(),
                "missing opening class baseline"
            );
        }
        let account = owner.account_id()?;
        let client = TBankClient::new(
            Environment::Sandbox,
            config.token.clone(),
            config.timeout_secs,
        )?;
        tokio::time::timeout(
            Duration::from_nanos(scope.max_age_ns),
            Box::pin(async {
                if !retained {
                    scope.refresh_reconciliation_listings(&client).await?;
                }
                let access = owner.account_access().await?;
                anyhow::ensure!(
                    access.full_access && access.opened_at.is_some(),
                    "sandbox derivative account inaccessible"
                );

                if owner.journal().rest_spot_baseline().is_none() {
                    scope.establish_flat_baseline(&client, &mut owner).await?;
                }
                anyhow::ensure!(
                    owner
                        .journal()
                        .rest_spot_baseline()
                        .is_some_and(|history| access.opened_at == Some(history.opened_at)),
                    "sandbox derivative account changed"
                );
                let cut = scope
                    .reconcile(&client, &mut owner, account, ClassRefresh::Full)
                    .await?;
                cut.require_fresh(clock(), scope.max_age_ns)?;
                let state = cut.account_state(account, &scope);
                let (status, _) = scope.mass_status(client_id, account, cut)?;
                Ok((state, status))
            }),
        )
        .await
        .context("sandbox derivative reconciliation timed out")?
    }
}

impl ClassScope {
    pub(crate) async fn read_observer_limits(
        &self,
        client: &TBankClient,
        owner: &SandboxOrderClient,
        prior: &crate::provider::ReconciledDays,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let journal = owner.journal();
        self.check_derivative_journal(journal)?;
        let provider = self.derivative_provider()?;
        owner.verify_no_stops().await?;
        let reports = client
            .observed_limits(journal.account(), &provider, self.max_age_ns, None, prior)
            .await?;
        owner.verify_no_stops().await?;

        let opening = journal.rest_spot_baseline();

        for report in &reports {
            // The live engine must never infer an external partial fill
            // from a summary without verified trades and commissions.
            anyhow::ensure!(
                report.filled_qty.is_zero(),
                "active external fills require reconciliation"
            );
            let request = report.client_order_id.context("missing broker request")?;
            let key = crate::history_recovery::opening_request_key(request.as_str());
            anyhow::ensure!(
                opening.is_none_or(|history| history.orders.values().all(|order| {
                    order.venue_order_id != report.venue_order_id
                        && crate::history_recovery::opening_request_key(&order.request_id) != key
                })),
                "active order conflicts with opening history"
            );
        }
        Ok(reports)
    }
}

impl ClassExecutionClient {
    pub(super) async fn retained_purchase_cut(
        &self,
        owner: &SandboxOrderClient,
    ) -> anyhow::Result<Option<ClassCut>> {
        let Some((cut, _)) = self
            .retained_purchase_reports(owner, &HashSet::new(), None)
            .await?
        else {
            return Ok(None);
        };
        // Status queries can report confirmed cancellations immediately.
        // Wallet publication waits for the engine to consume them.
        anyhow::ensure!(
            self.admission.state() == ClassAdmission::Offline
                || !cut
                    .orders
                    .iter()
                    .any(|row| row.order_status == OrderStatus::Canceled),
            "pending DAY cancellations require engine recovery"
        );
        Ok(Some(cut))
    }

    pub(super) fn has_observer_orders(&self) -> anyhow::Result<bool> {
        Ok(self
            .cache
            .try_borrow()?
            .has_orders_open(None, None, None, Some(&self.account), None))
    }

    pub(super) async fn live_observer_positions(
        &self,
        owner: &mut SandboxOrderClient,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        if owner.journal().rest_spot_baseline().is_none()
            || self.has_observer_orders()?
            || !owner.active_requests().await?.is_empty()
        {
            let cut = self.cut_with_owner(owner).await?;
            return self
                .scope
                .position_reports(self.account, &cut, cmd.instrument_id);
        }
        let retained = self.get_account().and_then(|account| account.last_event());
        let positions = self
            .scope
            .observer_position_reports(owner, cmd, retained.as_ref())
            .await?;
        anyhow::ensure!(
            !self.has_observer_orders()?,
            "working orders changed during position read"
        );
        Ok(positions)
    }

    pub(super) async fn live_observer_fills(
        &self,
        owner: &SandboxOrderClient,
        cmd: &GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let retained = self.get_account().and_then(|account| account.last_event());
        let fills = self
            .scope
            .observer_fill_reports(owner, cmd, true, retained.as_ref())
            .await?;
        anyhow::ensure!(
            !self.has_observer_orders()?,
            "working orders changed during fill read"
        );
        let cache = self.cache.try_borrow()?;
        ObserverRoutes {
            cache: &cache,
            client: self.id,
            trader: self.trader,
            account: self.account,
        }
        .verify_fills(&fills)?;
        Ok(fills)
    }

    pub(super) async fn live_observer_reports(
        &self,
        owner: &SandboxOrderClient,
        query: ObserverOrderQuery<'_>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let reports = tokio::time::timeout(
            Duration::from_nanos(self.scope.max_age_ns),
            Box::pin(async {
                if !self.has_observer_orders()? && owner.active_requests().await?.is_empty() {
                    let evidence = self.observer_evidence(Some(query))?;
                    let retained = self.get_account().and_then(|account| account.last_event());
                    let reports = match query {
                        ObserverOrderQuery::Batch(cmd) => {
                            let cancellations = if evidence.cancellations.is_empty() {
                                Vec::new()
                            } else {
                                self.query_observer_limits(owner, Some(query)).await?
                            };
                            self.scope
                                .quiet_derivative_orders(
                                    owner,
                                    cmd,
                                    true,
                                    None,
                                    retained.as_ref(),
                                    cancellations,
                                )
                                .await?
                        }
                        ObserverOrderQuery::Single(cmd) => vec![
                            self.scope
                                .quiet_derivative_order(owner, cmd, retained.as_ref())
                                .await?,
                        ],
                    };
                    anyhow::ensure!(
                        evidence == self.observer_evidence(Some(query))?,
                        "native order evidence changed during broker read"
                    );
                    return Ok(reports);
                }
                let selected = ObserverSelection::new(&self.scope, owner, query)?;
                if selected.ids.is_empty() {
                    let current = self.query_observer_limits(owner, Some(query)).await?;
                    return selected.finish(Vec::new(), current);
                }

                if let Some((cut, history)) = self
                    .retained_purchase_reports(owner, &selected.ids, selected.batch.map(|_| query))
                    .await?
                {
                    return selected.finish(history, cut.orders);
                }
                let retained = self.get_account().and_then(|account| account.last_event());
                let history = selected
                    .quiet_reports(&self.scope, owner, retained.as_ref())
                    .await?;
                let mut current = Vec::new();
                if selected.batch.is_some()
                    && (self.cache.try_borrow()?.has_orders_open(
                        None,
                        None,
                        None,
                        Some(&self.account),
                        None,
                    ) || !self
                        .observer_evidence(Some(query))?
                        .cancellations
                        .is_empty())
                {
                    current = self.query_observer_limits(owner, Some(query)).await?;
                    anyhow::ensure!(
                        current
                            .iter()
                            .all(|row| row.order_status == OrderStatus::Canceled),
                        "new working order during historical query"
                    );
                }
                selected.finish(history, current)
            }),
        )
        .await
        .context("observer order query timed out")??;
        let cache = self.cache.try_borrow()?;
        let routes = ObserverRoutes {
            cache: &cache,
            client: self.id,
            trader: self.trader,
            account: self.account,
        };
        routes.verify_orders(&reports)?;

        if let ObserverOrderQuery::Single(cmd) = query
            && let Some(request) = cmd.client_order_id
            && let [report] = reports.as_slice()
            && report.client_order_id.is_none()
        {
            // The response intentionally has no local ID. Also check the
            // lookup key itself for a collision after the asynchronous read.
            routes.resolve(report.account_id, Some(request), report.venue_order_id)?;
        }
        Ok(reports)
    }

    async fn retained_purchase_reports(
        &self,
        owner: &SandboxOrderClient,
        report_ids: &HashSet<&str>,
        query: Option<ObserverOrderQuery<'_>>,
    ) -> anyhow::Result<Option<(ClassCut, Vec<OrderStatusReport>)>> {
        if !self.observes_production_derivative() || self.local_contracts.active() {
            return Ok(None);
        }
        let prior = {
            let cache = self.cache.try_borrow()?;
            crate::provider::ReconciledDays::capture_owned(
                &cache,
                self.trader,
                self.id,
                self.account,
            )?
        };

        if prior.is_empty() || owner.active_requests().await?.is_empty() {
            return Ok(None);
        }
        // A closed order must never count towards the working collateral.
        // Confirm both sets in one inventory read, then price only the orders
        // which were still open in the native cache at the start of the cut.
        let evidence = self.observer_evidence(query)?;
        let mut reports = self
            .scope
            .read_observer_limits(&self.client, owner, &evidence.limits)
            .await?;
        evidence.restore_times(&mut reports)?;
        let (archived, working): (Vec<_>, Vec<_>) = reports.into_iter().partition(|row| {
            row.client_order_id
                .is_some_and(|id| evidence.cancellations.contains_key(&id))
        });
        let (mut cut, history) = self
            .scope
            .working_observer_cut(&self.client, owner, &prior, &working, report_ids)
            .await?;
        anyhow::ensure!(
            prior == self.observer_evidence(None)?.limits
                && evidence == self.observer_evidence(query)?,
            "working order cache changed during reconciliation"
        );

        if cut
            .orders
            .iter()
            .any(|row| row.order_status == OrderStatus::Canceled)
        {
            native_inventory(
                &self.cache,
                &self.scope,
                self.account,
                self.trader,
                self.id,
                &cut,
                InventoryCheck::RetainedPurchases,
            )?;
        } else {
            self.native_cut(&cut, false)?;
        }
        cut.orders.extend(archived);
        Ok(Some((cut, history)))
    }

    pub(super) async fn verify_observer_startup(
        &self,
        owner: &SandboxOrderClient,
        cut: &ClassCut,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let cancellations =
            if self
                .cache
                .try_borrow()?
                .has_orders_open(None, None, None, Some(&self.account), None)
            {
                let reports = self.observer_limit_reports(owner).await?;
                cut.require_fresh(clock(), self.scope.max_age_ns)?;
                reports
            } else {
                Vec::new()
            };
        native_inventory(
            &self.cache,
            &self.scope,
            self.account,
            self.trader,
            self.id,
            cut,
            InventoryCheck::ObserverStartup(&cancellations),
        )?;
        Ok(cancellations)
    }

    pub(super) async fn observer_limit_reports(
        &self,
        owner: &SandboxOrderClient,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        self.query_observer_limits(owner, None).await
    }

    fn observer_evidence(
        &self,
        query: Option<ObserverOrderQuery<'_>>,
    ) -> anyhow::Result<ObserverEvidence> {
        let cache = self.cache.try_borrow()?;
        let mut limits = crate::provider::ReconciledDays::capture_owned(
            &cache,
            self.trader,
            self.id,
            self.account,
        )?;
        let cancellations = if let Some(query) = query {
            limits.include_cancellations(&cache, self.trader, self.id, self.account, |order| {
                query.selects_cancellation(order)
                    && self.scope.listing(order.instrument_id()).is_ok_and(|item| {
                        matches!(
                            item.manifest.family,
                            InstrumentFamily::Future | InstrumentFamily::Option
                        )
                    })
            })?
        } else {
            HashMap::new()
        };
        Ok(ObserverEvidence {
            limits,
            cancellations,
        })
    }

    pub(super) async fn query_observer_limits(
        &self,
        owner: &SandboxOrderClient,
        query: Option<ObserverOrderQuery<'_>>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let prior = self.observer_evidence(query)?;
        let mut reports = self
            .scope
            .read_observer_limits(&self.client, owner, &prior.limits)
            .await?;
        anyhow::ensure!(
            prior == self.observer_evidence(query)?,
            "native order evidence changed during broker read"
        );
        prior.restore_times(&mut reports)?;
        let cache = self.cache.try_borrow()?;
        for report in &reports {
            prior.limits.should_publish(&cache, report)?;
        }
        Ok(reports)
    }

    pub(super) fn observes_production_derivative(&self) -> bool {
        self.client.environment() == Environment::Production && self.scope.is_derivative()
    }
}

pub(super) struct ContractPricing {
    previews: Vec<crate::provider::DerivativeOrderPreview>,
    pub(super) priced: Option<(PreparedOrder, crate::execution::SubmissionRisk<'static>)>,
    pub(super) cut: ClassCut,
}

// Preview and dispatch share broker checks. Only the live client may
// present a retained receipt and receive a dispatchable price.
async fn price_working_day(
    scope: &mut ClassScope,
    owner: &SandboxOrderClient,
    batch: &DerivativeBatch<'_>,
    risk: &crate::production_risk::ProductionDerivativeRisk,
    admitted: Option<ClientId>,
) -> anyhow::Result<ContractPricing> {
    let cmd = batch
        .standalone_command()
        .context("expected one additional DAY purchase")?;
    let journal = owner.journal();
    let (requests, mut units) = if let Some(client) = admitted {
        anyhow::ensure!(
            owner.allows_day_addition(),
            "additional DAY purchase disabled"
        );
        journal.check_contract_command(client, cmd, &scope.verified)?;
        journal.working_day_orders(cmd)?
    } else {
        journal.working_day_preview(cmd)?
    };
    let history = journal
        .rest_spot_baseline()
        .context("missing working DAY opening")?;
    let (client, _) = owner.private_transport();
    let first = client.account_access(journal.account()).await?;
    anyhow::ensure!(
        first.full_access && first.opened_at == Some(history.opened_at),
        "working DAY account changed"
    );
    scope.refresh_listings(&client).await?;
    let before = scope
        .working_day_snapshot(&client, owner, &requests)
        .await?;
    let [balance] = before.balances.as_slice() else {
        anyhow::bail!("missing working DAY wallet");
    };
    let id = cmd.instrument_id;
    let mut plan = batch.plan(|id| Ok(&scope.listing(id)?.manifest))?;
    let mut quote = plan
        .working_purchase(
            &client,
            batch,
            scope.listing(id)?,
            &scope.book,
            (journal.account(), scope.max_age_ns),
            (units.get(&id).copied().unwrap_or_default(), balance.free),
        )
        .await?;
    scope.refresh_listings(&client).await?;
    plan.verify_mappings(|id| Ok(&scope.listing(id)?.manifest.mapping))?;
    let orders = plan
        .confirm_prices(
            &client,
            batch,
            scope.instruments(),
            &scope.book,
            std::slice::from_mut(&mut quote),
            (journal.account(), scope.max_age_ns),
        )
        .await?;
    let cut = scope
        .working_day_snapshot(&client, owner, &requests)
        .await?;
    let statuses = plan
        .confirm_statuses(&client, scope.instruments(), &scope.book, cut.at)
        .await?;
    let access = client.account_access(journal.account()).await?;
    let end = clock();
    first
        .window
        .validate(end, scope.max_age_ns, scope.max_age_ns)?;
    before.verify_day_refresh(&cut, end, scope.max_age_ns)?;
    anyhow::ensure!(
        first.window.received_at <= before.started_at
            && before.at <= quote.observed_at
            && quote.observed_at <= cut.started_at,
        "working DAY wallet or chronology changed"
    );
    scope.confirm_preview(
        &mut quote,
        batch.instruction(),
        statuses.get(&id).context("missing DAY status")?,
        &access,
        history.opened_at,
        crate::accounts::ObservationWindow {
            started_at: cut.started_at,
            received_at: end,
        },
    )?;
    let left = before
        .production_inventory
        .as_deref()
        .context("missing initial DAY inventory")?;
    let right = cut
        .production_inventory
        .as_deref()
        .context("missing final DAY inventory")?;
    let funding = journal.price_working_day(&requests, risk, &quote, *balance)?;
    units.insert(id, quote.projected_units);
    let equity = risk.check_portfolio(
        scope.instruments(),
        &[left, right],
        units.into_iter().map(|(id, projected)| (id, 0, projected)),
        history.transfers.as_deref(),
        funding.fees_nanos,
        end,
    )?;
    anyhow::ensure!(
        funding.adjusted_equity_nanos == equity,
        "working DAY equity changed"
    );
    let mut order = orders.into_iter().next().context("missing DAY order")?;
    order.initial_submission_event(cmd, quote.account_id, None, end);
    let admission = journal.verify_day_preview(
        &order,
        risk,
        funding,
        end,
        scope.listing(id)?.manifest.expected_underlying_units,
    )?;
    let priced = if let Some(client) = admitted {
        journal.check_contract_command(client, cmd, &scope.verified)?;
        let evidence =
            crate::execution::SubmissionRisk::working_purchase(&order, &quote, admission)?;
        Some((order, evidence))
    } else {
        None
    };
    Ok(ContractPricing {
        previews: vec![quote],
        priced,
        cut,
    })
}

pub(super) async fn price_contracts(
    scope: &mut ClassScope,
    owner: &SandboxOrderClient,
    strategy: StrategyId,
    batch: &DerivativeBatch<'_>,
    risk: &crate::production_risk::ProductionDerivativeRisk,
    admitted: Option<ClientId>,
    trigger: Option<&crate::orders::DerivativeRelease>,
) -> anyhow::Result<ContractPricing> {
    anyhow::ensure!(
        trigger.is_none()
            || admitted.is_some()
                && trigger.is_some_and(|t| owner.contract_triggers.requires(t.limit.order_side)
                    && t.limit.reduce_only != owner.journal().requests().is_empty()),
        "unexpected contract trigger pricing"
    );
    let requests = batch.requests.as_ref();
    let account = owner.journal().account();
    let started = clock();
    risk.validate(account, strategy, scope.instruments(), started)?;
    anyhow::ensure!(
        requests
            .iter()
            .all(|request| risk.profile.limits.contains_key(&request.instrument_id)),
        "contract outside derivative profile"
    );
    let provider = scope.derivative_provider()?;
    let check_receipt = |scope: &ClassScope, client: ClientId| {
        let cmd = batch
            .standalone_command()
            .context("expected one contract command")?;
        owner
            .journal()
            .check_contract_command(client, cmd, &scope.verified)
    };

    let journal = owner.journal();

    if (admitted.is_none() || owner.allows_day_addition())
        && batch.instruction() == OrderInstruction::LimitDay
        && !journal.pending().is_empty()
    {
        return tokio::time::timeout(
            Duration::from_nanos(scope.max_age_ns),
            Box::pin(price_working_day(scope, owner, batch, risk, admitted)),
        )
        .await
        .context("working DAY preview timed out")?;
    }
    let settled = if journal.requests().is_empty() {
        if let Some(client) = admitted {
            check_receipt(scope, client)?;
        } else {
            batch.check_journal(journal)?;
        }
        None
    } else if let Some(cmd) = batch.standalone_command()
        && cmd.order_init.order_side == OrderSide::Buy
    {
        if let Some(client) = admitted {
            anyhow::ensure!(
                owner.allows_contract_reopening(),
                "contract entry limit reached"
            );
            check_receipt(scope, client)?;
        } else {
            journal.check_flat_contract_preview(cmd)?;
        }
        Some(HashMap::new())
    } else {
        if admitted.is_none() {
            batch.check_journal(journal)?;
        }
        Some(journal.settled_contract_units(batch, admitted.map(|id| (id, &scope.verified)))?)
    };
    let prior = owner
        .journal()
        .rest_spot_baseline()
        .context("verified derivative opening required")?;
    let (client, _) = owner.private_transport();
    tokio::time::timeout(
        Duration::from_nanos(scope.max_age_ns),
        Box::pin(async {
            let (mut previews, before, after, plan) = client
                .derivative_preview_cut(account, &provider, batch, scope.max_age_ns)
                .await?;
            let fees = risk.check_batch(&previews)?;
            scope.refresh_listings(&client).await?;
            if let Some(id) = admitted {
                check_receipt(scope, id)?;
                prior.opening_execution_facts(owner.account_id()?, scope.instruments())?;
            } else if settled.is_some() {
                prior.opening_execution_facts(owner.account_id()?, scope.instruments())?;
            } else {
                scope.check_derivative_journal(journal)?;
            }
            let (history, mut cut, _) = scope
                .verified_contract_history(&client, owner, &HashSet::new())
                .await?;

            if let Some(held) = &settled {
                cut.bind_settled_contracts(journal, owner.account_id()?, &history, held)?;
                for id in journal.requests() {
                    if journal
                        .latest(id)
                        .is_some_and(|state| state.lots_executed == 0)
                    {
                        let (raw, at) = owner.read_contract_state(id).await?;
                        journal.verify_unfilled_contract(id, raw, at)?;
                    }
                    let order = journal.order(id).context("missing local order")?;
                    anyhow::ensure!(
                        order.matches_listing(scope.listing(order.instrument())?),
                        "contract listing changed"
                    );
                }
                anyhow::ensure!(
                    previews.iter().all(|row| {
                        if held.is_empty() {
                            row.side == OrderSide::Buy
                                && row.position_units == 0
                                && row.projected_units > 0
                        } else {
                            held.get(&row.instrument_id) == Some(&row.position_units)
                                && (0..row.position_units).contains(&row.projected_units)
                        }
                    }),
                    "preview differs from settled contract holding"
                );
            } else {
                prior.verify_replay(&history)?;
                anyhow::ensure!(
                    prior.orders == history.orders,
                    "derivative opening order identities changed"
                );
            }
            let current = cut
                .production_inventory
                .as_deref()
                .context("missing production derivative inventory")?;
            after.verify_convergence(current, clock(), scope.max_age_ns, scope.max_age_ns)?;
            plan.verify_mappings(|id| Ok(&scope.listing(id)?.manifest.mapping))?;
            let orders = plan
                .confirm_prices(
                    &client,
                    batch,
                    scope.instruments(),
                    &scope.book,
                    &mut previews,
                    (account, scope.max_age_ns),
                )
                .await?;
            let priced_at = clock();
            let final_inventory = client
                .account_observation(account, scope.instruments())
                .await?;
            let withdrawal = client.account_withdrawal(account).await?;
            client.require_quiet_derivative_account(account).await?;
            let statuses = plan
                .confirm_statuses(
                    &client,
                    scope.instruments(),
                    &scope.book,
                    withdrawal.window.received_at,
                )
                .await?;
            let access = client.account_access(account).await?;
            let end = clock();
            anyhow::ensure!(
                started <= before.positions_window.started_at
                    && end
                        .as_u64()
                        .checked_sub(started.as_u64())
                        .is_some_and(|age| age <= scope.max_age_ns),
                "stale derivative profile preview"
            );
            current.verify_convergence(
                &final_inventory,
                end,
                scope.max_age_ns,
                scope.max_age_ns,
            )?;
            let balance = final_inventory.derivative_balance(
                scope.instruments(),
                &withdrawal,
                end,
                scope.max_age_ns,
            )?;
            anyhow::ensure!(
                cut.at <= priced_at
                    && priced_at <= final_inventory.positions_window.started_at
                    && cut.balances.as_slice() == [balance],
                "derivative wallet or chronology changed after repricing"
            );

            for preview in &mut previews {
                let status = statuses
                    .get(&preview.instrument_id)
                    .context("missing derivative status")?;
                scope.confirm_preview(
                    preview,
                    batch.instruction(),
                    status,
                    &access,
                    history.opened_at,
                    crate::accounts::ObservationWindow {
                        started_at: cut.at,
                        received_at: end,
                    },
                )?;
            }
            let equity = risk.check_portfolio(
                scope.instruments(),
                &[&before, &after, current, &final_inventory],
                plan.projections(),
                history.transfers.as_deref(),
                fees,
                end,
            )?;

            if batch.instruction() == OrderInstruction::LimitIoc {
                batch.verify_ioc_wallet(
                    account,
                    &history.positions,
                    scope.instruments(),
                    &orders,
                    &previews,
                    balance.free,
                )?;
            }

            if settled.as_ref().is_some_and(|held| !held.is_empty())
                && let ([order], [quote], Some(command)) = (
                    orders.as_slice(),
                    previews.as_slice(),
                    batch.standalone_command(),
                )
                && quote.exchange_limit_orders
            {
                let mut priced = order.clone();
                let id = priced.instrument();
                let target = nautilus_common::cache::netting_position_id(id, strategy);
                priced.reduction = Some((strategy, target));
                priced.derivative_release = trigger.cloned().map(Box::new);
                priced.initial_submission_event(
                    command,
                    quote.account_id,
                    trigger.map(|t| t.release.event_id),
                    end,
                );
                let evidence = crate::execution::SubmissionRisk::contract_reduction(
                    risk,
                    &history,
                    scope.listing(id)?,
                    &priced,
                    quote,
                    equity,
                    balance,
                )?;
                return Ok(ContractPricing {
                    previews,
                    priced: Some((priced, evidence)),
                    cut,
                });
            }
            // Use free cash even when other assets contribute to equity.
            // A short cover has different collateral rules from a purchase.
            if orders.iter().all(|order| {
                order.side() == OrderSide::Buy
                    && history
                        .positions
                        .get(&order.instrument())
                        .is_none_or(|held| *held >= Decimal::ZERO)
            }) {
                // For a standalone native purchase on a flat account, exercise
                // the same admission as dispatch. Never publish or persist
                // the preview event. Closed sessions still allow pricing.
                if let ([order], [quote], Some(command)) = (
                    orders.as_slice(),
                    previews.as_slice(),
                    batch.standalone_command(),
                ) && history.positions.is_empty()
                    && quote.exchange_limit_orders
                {
                    let mut priced = order.clone();
                    priced.derivative_release = trigger.cloned().map(Box::new);
                    priced.initial_submission_event(
                        command,
                        quote.account_id,
                        trigger.map(|t| t.release.event_id),
                        end,
                    );
                    let mut evidence = crate::execution::SubmissionRisk::opening_purchase(
                        risk,
                        &history,
                        scope.listing(order.instrument())?,
                        &priced,
                        quote,
                        equity,
                        balance.free,
                    )?;

                    if settled.is_some() {
                        evidence.bind_reopening(journal.ordered_contracts()?, history)?;
                    }
                    return Ok(ContractPricing {
                        previews,
                        priced: Some((priced, evidence)),
                        cut,
                    });
                }
                let reserves = risk.opening_reserves(
                    &history,
                    scope.instruments(),
                    &orders,
                    &previews,
                    equity,
                    balance.free,
                )?;

                if history.positions.is_empty()
                    && let Some(commands) = batch.independent_day_commands()
                    && previews.iter().all(|quote| quote.exchange_limit_orders)
                {
                    // These events stay on the preview copies. No receipt is
                    // written and no order is submitted by the price request.
                    let mut priced = orders;
                    anyhow::ensure!(priced.len() == commands.len(), "incomplete DAY commands");
                    for (order, command) in priced.iter_mut().zip(commands) {
                        order.initial_submission_event(command, owner.account_id()?, None, end);
                    }
                    risk.verify_day_reserves(
                        &history,
                        scope.instruments(),
                        &priced,
                        &previews,
                        &reserves,
                        end,
                    )?;
                }
                let funding = reserves.last().context("missing contract reserve")?;
                anyhow::ensure!(
                    funding.fees_nanos == fees
                        && funding.debit.checked_add(funding.remaining)
                            == Some(balance.free.as_decimal()),
                    "opening purchase quotes differ from final wallet or fees"
                );
            }
            Ok(ContractPricing {
                previews,
                priced: None,
                cut,
            })
        }),
    )
    .await
    .context("production derivative profile preview timed out")?
}

impl TBankProductionExecutionConfig {
    pub(crate) fn derivative_scope(&self) -> anyhow::Result<ClassScope> {
        let config = &self.reconciliation;
        let inventory = config
            .instruments
            .iter()
            .map(|item| item.manifest.clone())
            .collect::<Vec<_>>();
        let scope = std::iter::once(self.instrument)
            .chain(self.additional_instruments.iter().copied())
            .collect::<Vec<_>>();
        crate::execution_client::validate_production_scope(
            &inventory,
            &config.broker_account,
            &scope,
            None,
        )?;
        anyhow::ensure!(
            inventory.iter().any(|item| matches!(
                item.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            )),
            "expected production derivatives"
        );
        let mut result = ClassScope::from_validated(config, &self.terms, self.max_age_ns)?;
        // The journal header follows the explicit scope, independently of provider ordering.
        if result.instrument() != self.instrument {
            let listings = Arc::make_mut(&mut result.listings);
            let anchor = listings
                .iter()
                .position(|item| item.manifest.mapping.instrument == self.instrument)
                .context("missing production journal instrument")?;
            listings.swap(0, anchor);
            result.verified = listings[0].clone();
        }
        Ok(result)
    }

    pub(super) fn derivative_reconciliation_owner(&self) -> anyhow::Result<SandboxOrderClient> {
        self.checked_contract_owner(self.contract_journal_owner()?)
    }

    pub(super) fn derivative_runtime_owner(
        &self,
        client: ClientId,
        trader: TraderId,
    ) -> anyhow::Result<SandboxOrderClient> {
        let owner = self.contract_journal_owner()?;
        owner.journal().prepare_contract_recovery(
            client,
            trader,
            &self.reconciliation.instruments,
        )?;
        self.checked_contract_owner(owner)
    }

    fn checked_contract_owner(
        &self,
        owner: SandboxOrderClient,
    ) -> anyhow::Result<SandboxOrderClient> {
        let journal = owner.journal();
        if journal.requests().is_empty() {
            ClassScope::check_observer_journal(journal, self.instrument)?;
        } else {
            let ids = journal.production_contract_requests()?;
            anyhow::ensure!(
                journal.production_scope().iter().all(|id| self
                    .reconciliation
                    .instruments
                    .iter()
                    .any(|item| item.manifest.mapping.instrument == *id))
                    && ids
                        .iter()
                        .all(|id| journal.order(*id).is_some_and(|order| self
                            .reconciliation
                            .instruments
                            .iter()
                            .any(|item| order.matches_listing(item)))),
                "missing local contract listing"
            );
        }
        Ok(owner)
    }

    pub(super) fn derivative_observer(&self) -> anyhow::Result<SandboxOrderClient> {
        let owner = self.contract_journal_owner()?;
        ClassScope::check_observer_journal(owner.journal(), self.instrument)?;
        Ok(owner)
    }

    fn contract_journal_owner(&self) -> anyhow::Result<SandboxOrderClient> {
        let config = &self.reconciliation;
        SandboxOrderClient::reopen_production(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
            self.instrument,
            None,
        )
    }

    /// Recover a local futures or option execution or a group of DAY purchases with the node stopped.
    /// Verifies the quiet account and retains the complete settlement before returning native fills.
    /// This method never sends an order.
    ///
    /// # Errors
    /// Returns an error if history is incomplete or conflicting, orders are active or ownership is ambiguous.
    pub async fn recover_derivative_fills(&self) -> anyhow::Result<Vec<FillReport>> {
        let mut scope = self.derivative_scope()?;
        let mut owner = self.derivative_reconciliation_owner()?;
        let requests = owner.journal().production_contract_requests()?;
        let (client, _) = owner.private_transport();
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(async {
                scope.refresh_reconciliation_listings(&client).await?;
                let [id] = requests[..] else {
                    return scope
                        .recover_contract_group(&client, &mut owner, &requests)
                        .await;
                };
                let order = owner
                    .journal()
                    .order(id)
                    .context("missing contract intent")?;
                anyhow::ensure!(
                    order.matches_listing(scope.listing(order.instrument())?),
                    "contract listing changed"
                );
                let (history, _, _) = scope
                    .verified_contract_history(&client, &owner, &HashSet::new())
                    .await?;
                owner.retain_contract_execution(history)
            }),
        )
        .await
        .context("production derivative settlement timed out")?
    }

    pub(crate) async fn observer_order_reports(
        &self,
        query: ObserverOrderQuery<'_>,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let scope = self.derivative_scope()?;
        let owner = self.derivative_observer()?;
        let selected = ObserverSelection::new(&scope, &owner, query)?;
        let history = tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(selected.quiet_reports(&scope, &owner, None)),
        )
        .await
        .context("observer order query timed out")??;
        selected.finish(history, Vec::new())
    }

    /// Verify a single executed order on a quiet production derivatives account.
    /// Later orders accept the exact broker request ID or venue ID and retain no local client ID.
    ///
    /// # Errors
    /// Returns an error if the identity, order terms or account history cannot be verified.
    pub async fn derivative_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<OrderStatusReport> {
        let scope = self.derivative_scope()?;
        let owner = self.derivative_observer()?;
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(scope.quiet_derivative_order(&owner, cmd, None)),
        )
        .await
        .context("derivative order observation timed out")?
    }

    /// Reconcile terminal orders and identify missing broker terms without inventing reports.
    /// Requires a quiet production account and a stopped node. Opening orders retain
    /// their original observation time. Later external orders have no local client ID.
    ///
    /// # Errors
    /// Returns an error if the query, listing, account or execution history cannot be verified.
    pub async fn derivative_order_coverage(
        &self,
        cmd: &GenerateOrderStatusReports,
        include_opening: bool,
    ) -> anyhow::Result<crate::order_journal::OpeningOrderCoverage> {
        let scope = self.derivative_scope()?;
        let owner = self.derivative_observer()?;

        if let Some(id) = cmd.instrument_id {
            scope.listing(id)?;
        }
        let journal = owner.journal();
        let (at, ids) = journal.opening_order_scope(cmd)?;
        let prior = journal
            .rest_spot_baseline()
            .context("missing verified opening")?;
        let (scope, current, _) = scope.observer_report_snapshot(&owner, None).await?;
        prior.observed_order_coverage(
            &current,
            scope.instruments(),
            owner.account_id()?,
            (cmd, None),
            include_opening.then_some((at, &ids)),
        )
    }

    /// Query terminal derivative orders with executions since the verified opening.
    /// Requires a quiet account and an unlocked observer journal.
    ///
    /// # Errors
    /// Returns an error if order terms or account history cannot be independently confirmed.
    pub async fn derivative_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
        include_opening: bool,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let scope = self.derivative_scope()?;
        let owner = self.derivative_observer()?;
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(scope.quiet_derivative_orders(
                &owner,
                cmd,
                include_opening,
                None,
                None,
                Vec::new(),
            )),
        )
        .await
        .context("derivative order observation timed out")?
    }

    /// Reconcile current positions on a quiet derivatives account with the node stopped.
    /// The instrument filter restricts the result after the entire account is verified.
    ///
    /// # Errors
    /// Returns an error if the opening is missing, orders are active or history conflicts.
    pub async fn derivative_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let scope = self.derivative_scope()?;
        let owner = self.derivative_observer()?;
        scope.observer_position_reports(&owner, cmd, None).await
    }

    /// Query verified derivative fills since the journal opening on a quiet production account.
    /// Include opening trades explicitly to also return earlier executions. New broker
    /// fills have no local client order ID. This query leaves the journal unchanged.
    ///
    /// # Errors
    /// Returns an error if the opening is unverified, orders are active or history conflicts.
    pub async fn derivative_fill_reports(
        &self,
        cmd: &GenerateFillReports,
        include_opening: bool,
    ) -> anyhow::Result<Vec<FillReport>> {
        let scope = self.derivative_scope()?;
        let owner = self.derivative_observer()?;
        scope
            .observer_fill_reports(&owner, cmd, include_opening, None)
            .await
    }

    /// Price derivative limits under an operator profile with the node stopped.
    /// Requires a reconciled opening journal. No orders are sent or authorized.
    ///
    /// # Errors
    /// Returns an error if broker evidence conflicts with the journal, the account
    /// changes during pricing or the batch exceeds an operator limit.
    pub async fn preview_derivative_orders(
        &self,
        strategy: StrategyId,
        requests: &[crate::production_cash::ProductionOrderPreviewRequest],
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        self.preview_batch(strategy, &DerivativeBatch::limits(requests), risk)
            .await
    }

    /// Check native IOC limits from one strategy against the production opening and daily profile.
    /// Reduce-only estimates require a smaller absolute position without changing its sign.
    /// After local purchases, only the original trader and strategy may preview reduce-only
    /// sales, once every purchase is terminal and all executions and fees reconcile.
    /// Requires a stopped node. No order is sent and no capital is reserved.
    ///
    /// # Errors
    /// Returns an error if instructions are unsupported, identities repeat, risk limits fail or broker evidence conflicts.
    pub async fn preview_derivative_ioc(
        &self,
        orders: &[OrderInitialized],
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        self.preview_native_derivatives(OrderInstruction::LimitIoc, orders, risk)
            .await
    }

    /// Check independent DAY limits or one native DAY purchase list against the opening and profile.
    /// With working unfilled DAY purchases, pass one further purchase by the same owner.
    /// Its starting units include pending purchases of that contract. Free cash already
    /// excludes all existing reservations.
    /// Requires a stopped node. No order is sent and no capital is reserved.
    ///
    /// # Errors
    /// Returns an error if instructions are unsupported, identities repeat, risk limits fail or broker evidence conflicts.
    pub async fn preview_derivative_day(
        &self,
        orders: &[OrderInitialized],
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        self.preview_native_derivatives(OrderInstruction::LimitDay, orders, risk)
            .await
    }

    pub(crate) async fn preview_native_derivatives(
        &self,
        instruction: OrderInstruction,
        orders: &[OrderInitialized],
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        let (strategy, batch) =
            DerivativeBatch::native_limits(instruction, orders, &self.reconciliation.instruments)?;
        self.preview_batch(strategy, &batch, risk).await
    }

    async fn preview_batch(
        &self,
        strategy: StrategyId,
        batch: &DerivativeBatch<'_>,
        risk: &crate::production_risk::ProductionDerivativeRisk,
    ) -> anyhow::Result<Vec<crate::provider::DerivativeOrderPreview>> {
        let mut scope = self.derivative_scope()?;
        let owner = self.derivative_reconciliation_owner()?;
        let pricing =
            price_contracts(&mut scope, &owner, strategy, batch, risk, None, None).await?;
        Ok(pricing.previews)
    }

    pub(crate) async fn reconcile_contract_opening(&self) -> anyhow::Result<Vec<FillReport>> {
        let mut scope = self.derivative_scope()?;
        let mut owner = self.derivative_observer()?;
        let (client, _) = owner.private_transport();
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(async {
                scope.refresh_reconciliation_listings(&client).await?;
                scope.reconcile_observer_opening(&client, &mut owner).await
            }),
        )
        .await
        .context("mixed opening reconciliation timed out")?
    }

    /// Verify a production derivative account without starting a node.
    ///
    /// Include every security and contract. The first scoped ID must be a derivative.
    /// An unlocked journal can recover a single purchase or a group of DAY
    /// purchases with partial fills, cancellations and final settlements.
    /// The returned mass status covers the observation time only.
    ///
    /// # Errors
    /// Returns an error if the contract, cash, margin or order inventory cannot be verified.
    pub async fn refresh_derivative_state(
        &self,
        client_id: ClientId,
    ) -> anyhow::Result<(AccountState, ExecutionMassStatus)> {
        let config = &self.reconciliation;
        let mut scope = self.derivative_scope()?;
        let mut owner = self.derivative_reconciliation_owner()?;
        let account = owner.account_id()?;
        let client = TBankClient::new(
            Environment::Production,
            config.token.clone(),
            config.timeout_secs,
        )?;
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(async {
                scope.refresh_reconciliation_listings(&client).await?;
                let cut = scope
                    .reconcile(&client, &mut owner, account, ClassRefresh::Full)
                    .await?;
                let state = cut.account_state(account, &scope);
                let (status, _) = scope.mass_status(client_id, account, cut)?;
                Ok((state, status))
            }),
        )
        .await
        .context("production derivative observation timed out")?
    }
}

#[cfg(test)]
mod tests {
    use nautilus_common::{
        clock::VirtualClock,
        factories::{ClientConfig, ExecutionClientFactory},
    };

    use super::*;
    use crate::execution_client::{TBankProductionExecutionFactory, TBankReconciliationConfig};

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    #[tokio::test]
    async fn observer_day_query_waits_for_a_new_native_poll(#[case] family: InstrumentFamily) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            instruments::InstrumentAny,
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        let (mut item, dated) = crate::orders::tests::fixture();
        item.manifest.family = family;
        let instrument = dated.instrument;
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
            terms: vec![dated],
            max_age_ns: 30_000_000_000,
            instrument,
            additional_instruments: Vec::new(),
        };
        config.create_journal().unwrap();
        let id = ClientOrderId::from("ACK-1");
        let venue = VenueOrderId::from("DAY-1");
        let account = Environment::Production.account_id("account").unwrap();
        let order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument)
            .client_order_id(id)
            .side(OrderSide::Buy)
            .price(Price::from("1.00"))
            .quantity(Quantity::from(1))
            .time_in_force(TimeInForce::Day)
            .build();
        let mut init = order.init_event().clone();
        init.reconciliation = true;
        let trader = init.trader_id;
        let strategy = init.strategy_id;
        let accepted = OrderAccepted::new(
            trader,
            strategy,
            instrument,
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
        let cache = Rc::new(RefCell::new(Cache::default()));
        let contract = match family {
            InstrumentFamily::Future => {
                InstrumentAny::FuturesContract(super::super::tests::replay_future(instrument))
            }
            InstrumentFamily::Option => {
                InstrumentAny::OptionContract(super::super::tests::replay_option(instrument))
            }
            _ => unreachable!(),
        };
        cache.borrow_mut().add_instrument(contract).unwrap();
        let client_id = ClientId::from("TBANK");
        cache
            .borrow_mut()
            .add_order(order, None, Some(client_id), false)
            .unwrap();
        cache
            .borrow_mut()
            .add_venue_order_id(&id, &venue, false)
            .unwrap();
        let mut client = ClassExecutionClient::new(
            client_id,
            trader,
            CacheView::new(cache.clone()),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::ProductionDerivative(&config),
        )
        .unwrap();
        let mut query = QueryOrder::new(
            trader,
            None,
            strategy,
            instrument,
            id,
            None,
            UUID4::new(),
            16.into(),
            None,
            None,
            None,
        );
        assert!(client.query_order(query.clone()).is_err());
        client.connected = true;
        assert!(client.query_order(query.clone()).is_err());
        assert!(
            client
                .admission
                .transition(ClassAdmission::Offline, ClassAdmission::Ready)
        );
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ExecutionEvent>();
        let poll = client.lifecycle_poll(EventSender::from(tx)).unwrap();
        query.venue_order_id = Some(VenueOrderId::from("OTHER"));
        assert!(client.query_order(query.clone()).is_err());
        assert!(client.day_queries.borrow().0.is_empty());
        query.venue_order_id = None;
        client.query_order(query.clone()).unwrap();
        query.venue_order_id = Some(venue);
        client.query_order(query.clone()).unwrap();
        let dispatched = client.day_queries.take();
        assert_eq!(dispatched.0.len(), 1);
        let mut report = OrderStatusReport::new(
            account,
            instrument,
            Some(id),
            venue,
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Day,
            OrderStatus::Accepted,
            Quantity::from(1),
            Quantity::from(0),
            12.into(),
            clock(),
            clock(),
            None,
        );
        report.price = Some(Price::from("1.00"));
        let answer = |queries| {
            let prior = crate::provider::ReconciledDays::capture_owned(
                &cache.borrow(),
                trader,
                client_id,
                account,
            )
            .unwrap();
            let (tx, reply) = tokio::sync::oneshot::channel();
            *poll.pending.borrow_mut() = Some((ClassAdmission::Ready, queries, reply));
            tx.send(Ok(LifecycleUpdate::Orders(prior, vec![report.clone()])))
                .ok()
                .unwrap();
            poll.tick().unwrap();
        };
        answer(DayQueries::default());
        assert!(rx.try_recv().is_err());
        assert!(!client.day_queries.borrow().selects(&report));
        client.query_order(query.clone()).unwrap();
        assert!(client.day_queries.borrow().selects(&report));
        answer(dispatched);
        let ExecutionEvent::Report(ExecutionReport::Order(actual)) = rx.try_recv().unwrap() else {
            panic!("expected an order status report");
        };
        assert_eq!(*actual, report);
        assert!(rx.try_recv().is_err());
        assert!(client.day_queries.borrow().selects(&report));
        report.venue_order_id = VenueOrderId::from("REPLACED");
        assert!(!client.day_queries.borrow().selects(&report));
        cache
            .borrow_mut()
            .add_venue_order_id(&id, &report.venue_order_id, true)
            .unwrap();
        assert!(client.query_order(query).is_err());
        assert!(client.queries.0.borrow().is_empty());
    }

    #[rstest::rstest]
    fn observer_history_requires_matching_native_ownership_and_execution(
        #[values(true, false)] reconciled: bool,
    ) {
        use nautilus_model::{
            enums::{LiquiditySide, OrderType, TimeInForce},
            identifiers::TradeId,
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        let id = ClientOrderId::from("ACK-1");
        let account = AccountId::from("TBANK-001");
        let client = ClientId::from("TBANK");
        let instrument = InstrumentId::from("FUT.MOEX");
        let venue = VenueOrderId::from("DAY-1");
        let trade = TradeId::from("trade-1");
        let price = Price::from("1.00");
        let qty = Quantity::from(1);
        let fee = Money::from("0.01 RUB");
        let mut init = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(instrument)
            .client_order_id(id)
            .side(OrderSide::Buy)
            .price(price)
            .quantity(qty)
            .time_in_force(TimeInForce::Day)
            .build()
            .init_event()
            .clone();
        init.reconciliation = reconciled;
        let trader = init.trader_id;
        let accepted = OrderAccepted::new(
            trader,
            init.strategy_id,
            instrument,
            id,
            venue,
            account,
            UUID4::new(),
            12.into(),
            15.into(),
            reconciled,
            None,
        );
        let mut order = OrderAny::from_events(vec![
            OrderEventAny::Initialized(init),
            OrderEventAny::Accepted(accepted),
        ])
        .unwrap();
        let contract =
            InstrumentAny::FuturesContract(super::super::tests::replay_future(instrument));
        let event = TestOrderEventStubs::filled(
            &order,
            &contract,
            Some(trade),
            None,
            Some(price),
            Some(qty),
            None,
            Some(fee),
            Some(20.into()),
            Some(account),
        );
        order.apply(event).unwrap();
        let mut report = OrderStatusReport::new(
            account,
            instrument,
            Some(id),
            venue,
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Day,
            OrderStatus::Filled,
            qty,
            qty,
            12.into(),
            20.into(),
            30.into(),
            None,
        );
        report.price = Some(price);
        let fill = FillReport::new(
            account,
            instrument,
            venue,
            trade,
            OrderSide::Buy,
            qty,
            price,
            fee,
            LiquiditySide::NoLiquiditySide,
            Some(id),
            None,
            20.into(),
            30.into(),
            None,
        );
        let mut cache = Cache::default();
        cache.add_order(order, None, Some(client), false).unwrap();
        cache.add_venue_order_id(&id, &venue, false).unwrap();
        let routes = ObserverRoutes {
            cache: &cache,
            client,
            trader,
            account,
        };
        assert_eq!(
            routes.verify_orders(std::slice::from_ref(&report)).is_ok(),
            reconciled
        );
        assert_eq!(
            routes.verify_fills(std::slice::from_ref(&fill)).is_ok(),
            reconciled
        );

        for foreign in [
            ObserverRoutes {
                client: ClientId::from("OTHER"),
                ..routes
            },
            ObserverRoutes {
                trader: TraderId::from("OTHER-001"),
                ..routes
            },
            ObserverRoutes {
                account: AccountId::from("TBANK-002"),
                ..routes
            },
        ] {
            assert!(
                foreign
                    .verify_orders(std::slice::from_ref(&report))
                    .is_err()
            );
            assert!(foreign.verify_fills(std::slice::from_ref(&fill)).is_err());
        }
        let other = InstrumentId::from("OTHER.MOEX");
        assert!(
            routes
                .verify_orders(&[
                    report.clone(),
                    OrderStatusReport {
                        instrument_id: other,
                        ..report.clone()
                    }
                ])
                .is_err()
        );
        assert!(
            routes
                .verify_orders(&[OrderStatusReport {
                    price: Some(Price::from("1.01")),
                    ..report
                }])
                .is_err()
        );

        for conflict in [
            FillReport {
                trade_id: TradeId::from("unknown"),
                ..fill.clone()
            },
            FillReport {
                instrument_id: other,
                ..fill.clone()
            },
            FillReport {
                order_side: OrderSide::Sell,
                ..fill.clone()
            },
            FillReport {
                commission: Money::from("0.02 RUB"),
                ..fill.clone()
            },
            FillReport {
                last_px: Price::from("0.99"),
                ..fill.clone()
            },
            FillReport {
                ts_event: 21.into(),
                ..fill.clone()
            },
        ] {
            assert!(routes.verify_fills(&[fill.clone(), conflict]).is_err());
        }
    }

    #[rstest::rstest]
    fn observer_reports_reject_conflicting_native_routes() {
        let mut cache = Cache::default();
        let request = ClientOrderId::from("ACK-1");
        let venue = VenueOrderId::from("DAY-1");
        let other = VenueOrderId::from("DAY-2");
        let verify = |cache: &Cache, id, venue| {
            verify_external_routes(cache, [(None, other), (id, venue)].into_iter())
        };
        assert!(verify(&cache, None, venue).is_ok());
        cache.add_venue_order_id(&request, &venue, false).unwrap();
        assert!(verify(&cache, None, venue).is_err());
        assert!(verify(&cache, Some(request), venue).is_ok());
        assert!(verify(&cache, Some(request), other).is_err());
        assert!(verify(&cache, Some(ClientOrderId::from("ACK-2")), venue).is_err());
        cache
            .add_venue_order_id(&request, &VenueOrderId::from("DAY-3"), true)
            .unwrap();
        assert!(verify(&cache, Some(request), venue).is_err());
    }

    #[rstest::rstest]
    fn observer_history_cancellation_requires_new_confirmation_and_preserves_time() {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        let mut order = OrderTestBuilder::new(OrderType::Limit)
            .instrument_id(InstrumentId::from("FUT.MOEX"))
            .client_order_id(ClientOrderId::from("ACK-1"))
            .side(OrderSide::Buy)
            .price(Price::from("1.00"))
            .quantity(Quantity::from(1))
            .time_in_force(TimeInForce::Day)
            .build();
        let account = AccountId::from("TBANK-001");
        let venue = VenueOrderId::from("DAY-1");
        order
            .apply(TestOrderEventStubs::submitted(&order, account))
            .unwrap();
        order
            .apply(TestOrderEventStubs::accepted(&order, account, venue))
            .unwrap();
        order
            .apply(TestOrderEventStubs::canceled(&order, account, Some(venue)))
            .unwrap();
        let id = order.client_order_id();
        let mut one = GenerateOrderStatusReport::new(
            UUID4::new(),
            30.into(),
            Some(order.instrument_id()),
            Some(id),
            None,
            None,
            None,
            None,
        );
        assert!(ObserverOrderQuery::Single(&one).selects_cancellation(&order));
        one.venue_order_id = Some(VenueOrderId::from("OTHER"));
        assert!(!ObserverOrderQuery::Single(&one).selects_cancellation(&order));
        one.client_order_id = None;
        one.venue_order_id = Some(venue);
        assert!(ObserverOrderQuery::Single(&one).selects_cancellation(&order));
        let at = order.ts_last();
        let mut batch = GenerateOrderStatusReports::new(
            UUID4::new(),
            at,
            false,
            None,
            Some(at),
            Some(at),
            None,
            None,
            None,
        );
        assert!(ObserverOrderQuery::Batch(&batch).selects_cancellation(&order));
        batch.open_only = true;
        assert!(!ObserverOrderQuery::Batch(&batch).selects_cancellation(&order));
        batch.open_only = false;
        batch.end = None;
        batch.start = Some((at.as_u64() + 1).into());
        assert!(!ObserverOrderQuery::Batch(&batch).selects_cancellation(&order));

        let retained = ObserverEvidence {
            limits: crate::provider::ReconciledDays::default(),
            cancellations: HashMap::from([(id, 18.into())]),
        };
        let report = OrderStatusReport::new(
            account,
            order.instrument_id(),
            Some(id),
            venue,
            Some(OrderSide::Buy),
            OrderType::Limit,
            TimeInForce::Day,
            OrderStatus::Canceled,
            Quantity::from(1),
            Quantity::from(0),
            12.into(),
            25.into(),
            25.into(),
            None,
        );
        let mut stale = report.clone();
        stale.ts_init = 17.into();
        let mut active = report.clone();
        active.order_status = OrderStatus::Accepted;
        let mut partial = report.clone();
        partial.filled_qty = Quantity::from(1);

        for mut invalid in [
            vec![],
            vec![stale],
            vec![active],
            vec![partial],
            vec![report.clone(), report.clone()],
        ] {
            assert!(retained.restore_times(&mut invalid).is_err());
        }
        let mut verified = [report];
        retained.restore_times(&mut verified).unwrap();
        assert_eq!(verified[0].ts_last, UnixNanos::from(18_u64));
        assert_eq!(verified[0].ts_init, UnixNanos::from(25_u64));
    }

    #[rstest::rstest]
    #[case::all(None, None, true, true)]
    #[case::opening_boundary(Some(15), Some(15), true, false)]
    #[case::after_opening(Some(16), None, false, true)]
    #[case::before_opening(None, Some(14), false, false)]
    fn observer_batch_keeps_working_orders_outside_closed_window(
        #[case] start: Option<u64>,
        #[case] end: Option<u64>,
        #[case] opening: bool,
        #[case] canceled: bool,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            types::Quantity,
        };

        let instrument = InstrumentId::from("FIRST.MOEX");
        let other = InstrumentId::from("SECOND.MOEX");
        let report = |venue: &str, id, status, time: u64| {
            OrderStatusReport::new(
                AccountId::from("TBANK-001"),
                id,
                Some(ClientOrderId::from(venue)),
                VenueOrderId::from(venue),
                Some(OrderSide::Buy),
                OrderType::Limit,
                TimeInForce::Day,
                status,
                Quantity::from(1),
                Quantity::from(u64::from(status == OrderStatus::Filled)),
                time.into(),
                25.into(),
                25.into(),
                None,
            )
        };
        let cmd = GenerateOrderStatusReports::new(
            UUID4::new(),
            20.into(),
            false,
            Some(instrument),
            start.map(Into::into),
            end.map(Into::into),
            None,
            None,
            None,
        );
        let archived = report("OLD", instrument, OrderStatus::Filled, 10);
        let current = vec![
            report("OTHER", other, OrderStatus::Accepted, 16),
            report("CANCELED", instrument, OrderStatus::Canceled, 18),
            report("LIVE", instrument, OrderStatus::Accepted, 17),
        ];
        let selection = ObserverSelection {
            ids: if opening {
                HashSet::from(["old"])
            } else {
                HashSet::new()
            },
            batch: Some((&cmd, 15.into())),
        };
        let history = if opening {
            vec![archived.clone()]
        } else {
            Vec::new()
        };
        let mut all = cmd.clone();
        all.instrument_id = None;
        let account = ObserverSelection {
            ids: selection.ids.clone(),
            batch: Some((&all, 15.into())),
        };
        let combined = account.finish(history.clone(), current.clone()).unwrap();
        let rows = selection.finish(history, current.clone()).unwrap();
        assert_eq!(combined.len(), rows.len() + 1);
        assert_eq!(combined[usize::from(opening)].instrument_id, other);
        assert_eq!(
            combined
                .iter()
                .filter(|row| row.instrument_id == instrument)
                .map(|row| row.venue_order_id)
                .collect::<Vec<_>>(),
            rows.iter()
                .map(|row| row.venue_order_id)
                .collect::<Vec<_>>()
        );
        assert_eq!(rows.len(), 1 + usize::from(opening) + usize::from(canceled));
        assert_eq!(
            rows[usize::from(opening)].venue_order_id,
            VenueOrderId::from("LIVE")
        );
        assert_eq!(rows[usize::from(opening)].ts_last, UnixNanos::from(25_u64));
        if opening {
            assert_eq!(rows[0].ts_last, UnixNanos::from(15_u64));
            assert!(selection.finish(Vec::new(), current.clone()).is_err());
        }

        if canceled {
            let last = rows.last().unwrap();
            assert_eq!(last.order_status, OrderStatus::Canceled);
            assert_eq!(last.ts_last, UnixNanos::from(25_u64));
        }
        let single = ObserverSelection {
            ids: HashSet::from(["old"]),
            batch: None,
        };
        let one = single.finish(vec![archived], current).unwrap();
        assert_eq!(one.len(), 1);
        assert_eq!(one[0].venue_order_id, VenueOrderId::from("OLD"));
        assert_eq!(one[0].ts_last, UnixNanos::from(25_u64));
    }

    #[rstest::rstest]
    #[case("stable", Some(true))]
    #[case("closed", Some(false))]
    #[case("reopened", Some(false))]
    #[case("dealer", Some(false))]
    #[case("stale", None)]
    #[case("future", None)]
    #[case("permission", None)]
    #[case("account", None)]
    #[case("opening", None)]
    #[case("listing", None)]
    #[case("terms", None)]
    #[case("last_trade", None)]
    #[case("old_reference", None)]
    #[case("future_reference", None)]
    fn derivative_preview_rechecks_after_history(
        #[case] change: &str,
        #[case] expected: Option<bool>,
    ) {
        use crate::{
            accounts::{AccountAccess, ObservationWindow},
            market::TradingStatus,
            provider::DerivativeOrderPreview,
        };

        let (mut verified, terms) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Option;
        verified.source = serde_json::json!({"instrument":{
            "firstTradeDate":"1970-01-01T00:00:00.000000001Z",
            "lastTradeDate":"1970-01-01T00:00:00.000000020Z",
            "expirationDate":"1970-01-01T00:00:00.000000030Z"
        }});

        verified.observed_at = match change {
            "old_reference" => 9,
            "future_reference" => 14,
            _ => 10,
        }
        .into();
        if change == "terms" {
            verified.terms_id = "revised".into();
        }
        let id = verified.manifest.mapping.instrument;
        let scope = ClassScope {
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            listings: Arc::default(),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 1,
        };
        let zero = Money::zero(Currency::RUB());
        let mut preview = DerivativeOrderPreview {
            account_id: Environment::Production.account_id("account").unwrap(),
            instrument_id: id,
            side: OrderSide::Buy,
            lots: 1,
            max_lots: 2,
            position_units: 0,
            projected_units: 10,
            required_cash: zero,
            remaining_cash: zero,
            commission: zero,
            exchange_limit_orders: change != "reopened",
            observed_at: 10.into(),
        };
        let status = TradingStatus {
            instrument: if change == "listing" {
                InstrumentId::from("OTHER.MOEX")
            } else {
                id
            },
            source_status: if change == "dealer" {
                "SECURITY_TRADING_STATUS_DEALER_NORMAL_TRADING"
            } else {
                "SECURITY_TRADING_STATUS_NORMAL_TRADING"
            }
            .into(),
            limit_orders: change != "closed",
            market_orders: false,
            api_trading: true,
            observed_at: match change {
                "stale" => 12,
                "future" => 16,
                _ => 14,
            }
            .into(),
        };
        let access = AccountAccess {
            account: if change == "account" {
                "other"
            } else {
                "account"
            }
            .into(),
            full_access: change != "permission",
            opened_at: Some(if change == "opening" { 2 } else { 1 }.into()),
            window: ObservationWindow {
                started_at: 15.into(),
                received_at: 17.into(),
            },
        };
        let end = if change == "last_trade" { 20 } else { 19 };
        let result = scope.confirm_preview(
            &mut preview,
            OrderInstruction::LimitIoc,
            &status,
            &access,
            1.into(),
            ObservationWindow {
                started_at: 13.into(),
                received_at: end.into(),
            },
        );
        assert_eq!(
            result.ok().map(|()| preview.exchange_limit_orders),
            expected
        );
        assert_eq!(preview.observed_at, UnixNanos::from(10));
    }

    #[rstest::rstest]
    fn sandbox_preview_carries_collateral_and_prior_debits(#[values(false, true)] reverse: bool) {
        let mut legs = [
            ClassBudget {
                tail_debit: Decimal::ZERO,
                lots: 1,
                debit: Decimal::from(30),
                remaining: Decimal::from(50),
            },
            ClassBudget {
                tail_debit: Decimal::ZERO,
                lots: 1,
                debit: Decimal::from(20),
                remaining: Decimal::from(80),
            },
        ];

        if reverse {
            legs.reverse();
        }
        let mut spent = Decimal::ZERO;
        let mut free = Decimal::from(100);
        for leg in legs {
            let reserve = leg.reserve_preview(&mut spent, &mut free).unwrap();
            assert_eq!(reserve.as_decimal(), free);
        }
        assert_eq!(free, Decimal::from(30));
        assert_eq!(spent, Decimal::from(50));

        let mut final_leg = ClassBudget {
            tail_debit: Decimal::ZERO,
            lots: 1,
            debit: Decimal::new(30_000_000_001, 9),
            remaining: Decimal::new(69_999_999_999, 9),
        };
        assert!(final_leg.reserve_preview(&mut spent, &mut free).is_err());
        assert_eq!((spent, free), (Decimal::from(50), Decimal::from(30)));
        final_leg.debit = Decimal::from(30);
        final_leg.remaining = Decimal::from(70);
        assert!(
            final_leg
                .reserve_preview(&mut spent, &mut free)
                .unwrap()
                .as_decimal()
                .is_zero()
        );
        assert_eq!(spent, Decimal::from(80));
    }

    #[rstest::rstest]
    fn derivative_day_reserves_each_side_of_independent_futures() {
        let (mut future, mut terms) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let mut peer = future.clone();
        peer.manifest.mapping.instrument = InstrumentId::from("SHORT.MOEX");
        let mut funding = DayFunding::default();
        let margins = (Decimal::from(15), Decimal::from(25));
        funding
            .reserve_futures(&future, Decimal::TEN, true, margins)
            .unwrap();
        funding
            .reserve_futures(&peer, Decimal::from(-20), false, margins)
            .unwrap();
        assert_eq!(funding.held_margin, Decimal::from(65));

        for (held, purchasing, rates) in [
            (-10, true, margins),
            (-11, false, margins),
            (-10, false, (Decimal::ONE, Decimal::ZERO)),
            (-20, false, (Decimal::ONE, Decimal::MAX)),
        ] {
            assert!(
                funding
                    .reserve_futures(&peer, Decimal::from(held), purchasing, rates)
                    .is_err()
            );
        }
        assert_eq!(funding.held_margin, Decimal::from(65));

        let (profile, _, _) = crate::production_risk::tests::setup();
        let mut risk = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::from([(peer.manifest.mapping.instrument, 20)]),
            max_batch_debit_rub_nanos: 25_000_000_000,
            min_free_rub_nanos: 10_000_000_000,
        };
        terms.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::ONE,
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("purchase"),
            &future,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(20),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        funding
            .add(
                &risk,
                &order,
                Decimal::TEN,
                1,
                Decimal::from(25),
                Decimal::ONE,
            )
            .unwrap();
        let budget = |risk: &crate::production_risk::ProductionDerivativeRisk, locked: Decimal| {
            let wallet = AccountBalance::new_checked(
                Money::from("100 RUB"),
                Money::from_decimal_exact(locked, Currency::RUB()).unwrap(),
                Money::from_decimal_exact(Decimal::from(100) - locked, Currency::RUB()).unwrap(),
            )
            .unwrap();
            funding.budget(
                &wallet,
                locked,
                Decimal::from(25),
                DayAction::Purchase {
                    tail_debit: Decimal::ZERO,
                },
                1,
                risk,
            )
        };
        assert_eq!(
            budget(&risk, Decimal::from(60)).unwrap().remaining,
            Decimal::TEN
        );
        assert!(budget(&risk, Decimal::new(65_000_000_001, 9)).is_err());
        risk.min_free_rub_nanos += 1;
        assert!(budget(&risk, Decimal::from(60)).is_err());
    }

    #[rstest::rstest]
    fn derivative_day_counts_remaining_units_and_reserves_cash_once() {
        let (profile, _, _) = crate::production_risk::tests::setup();
        let mut risk = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 60_000_000_000,
            min_free_rub_nanos: 10_000_000_000,
        };
        let order = crate::orders::tests::prepared_for(InstrumentFamily::Option);
        let mut funding = DayFunding::default();
        for _ in 0..2 {
            funding
                .add(
                    &risk,
                    &order,
                    Decimal::ZERO,
                    1,
                    Decimal::from(30),
                    Decimal::ONE,
                )
                .unwrap();
        }
        assert_eq!(funding.projected[&order.instrument()], (0, 20));
        assert_eq!(funding.fees, Decimal::TWO);
        let wallet = AccountBalance::new_checked(
            Money::from("100 RUB"),
            Money::from("60 RUB"),
            Money::from("40 RUB"),
        )
        .unwrap();
        let budget = |risk: &crate::production_risk::ProductionDerivativeRisk, margin| {
            funding.budget(
                &wallet,
                margin,
                Decimal::from(30),
                DayAction::Purchase {
                    tail_debit: Decimal::ZERO,
                },
                1,
                risk,
            )
        };
        // The same total exposure fits with one already reserved order.
        // Two unsubmitted purchases would exceed the free balance.
        assert!(
            funding
                .budget(
                    &wallet,
                    Decimal::ZERO,
                    Decimal::from(30),
                    DayAction::Purchase {
                        tail_debit: Decimal::from(30)
                    },
                    1,
                    &risk
                )
                .is_err()
        );
        let replacement = |margin| {
            funding.budget(
                &wallet,
                margin,
                Decimal::from(30),
                DayAction::Replace,
                1,
                &risk,
            )
        };
        assert_eq!(
            replacement(Decimal::from(20)).unwrap().remaining,
            Decimal::from(20)
        );
        assert!(replacement(Decimal::new(30_000_000_001, 9)).is_err());
        let leg = budget(&risk, Decimal::from(30)).unwrap();
        assert_eq!(leg.debit, Decimal::from(30));
        assert_eq!(leg.remaining, Decimal::from(10));
        assert!(budget(&risk, Decimal::new(30_000_000_001, 9)).is_err());
        risk.min_free_rub_nanos += 1;
        assert!(budget(&risk, Decimal::ZERO).is_err());
        risk.min_free_rub_nanos = 0;
        risk.max_batch_debit_rub_nanos -= 1;
        assert!(budget(&risk, Decimal::ZERO).is_err());
        assert!(
            funding
                .add(&risk, &order, Decimal::ZERO, 1, Decimal::ONE, Decimal::ZERO)
                .is_err()
        );
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn derivative_day_amendment_preserves_other_contract_across_restart(
        #[case] target_family: InstrumentFamily,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::{OrderTestBuilder, stubs::TestOrderEventStubs},
            types::{Price, Quantity},
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{BrokerOrderObservation, BrokerOrderStatus, tests::fixture},
            production_risk::{DerivativeAdmission, ProductionDerivativeRisk, tests::setup},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("amendment.jsonl");
        let account = Environment::Sandbox.account_id("account").unwrap();
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        crate::recovery::tests::retain_cash_baseline(&mut journal);
        let (mut profile, _, at) = setup();
        let (mut future, mut points) = fixture();
        future.observed_at = at;
        future.manifest.family = InstrumentFamily::Future;
        let mut option = future.clone();
        let mut premium = points.clone();
        points.money.quotation = QuoteConvention::Points {
            tick_value: Decimal::ONE,
        };
        premium.instrument = InstrumentId::from("OPTION.MOEX");
        premium.id = "premium".into();
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.mapping.instrument = premium.instrument;
        option.manifest.mapping.uid = "option".into();
        option.manifest.position_uid = "option-position".into();
        option.terms_id = premium.id.clone();
        profile.limits.insert(
            premium.instrument,
            profile.limits[&points.instrument].clone(),
        );
        let mut risk = ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::new(),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 10,
        };
        let scope = ClassScope {
            listings: Arc::from([future.clone(), option.clone()]),
            verified: future.clone(),
            book: Arc::new(TermsBook::new(vec![points.clone(), premium.clone()]).unwrap()),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 100,
            max_pages: 1,
        };
        let funding = |projected| DerivativeFunding {
            held: 0,
            projected,
            debit: Decimal::new(90, 9),
            queue_debit: Decimal::ZERO,
            remaining: Decimal::new(10, 9),
            adjusted_equity_nanos: 902,
            fees_nanos: 1,
        };
        let mut orders = Vec::new();
        for (item, terms) in [(&future, &points), (&option, &premium)] {
            let mut native = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(terms.instrument)
                .client_order_id(ClientOrderId::from(item.manifest.mapping.uid.as_str()))
                .side(OrderSide::Buy)
                .time_in_force(TimeInForce::Day)
                .quantity(Quantity::from(20))
                .price(Price::from("100.00"))
                .build();
            let cmd =
                SubmitOrder::from_order(&native, native.trader_id(), None, None, UUID4::new(), at);
            risk.profile.strategy_id = cmd.strategy_id;
            let mut order = PreparedOrder::prepare(
                "account",
                cmd.command_id,
                cmd.client_order_id,
                item,
                terms,
                OrderSide::Buy,
                OrderInstruction::LimitDay,
                20.into(),
                Some(100.into()),
                at,
                100,
            )
            .unwrap();
            let event = order.initial_submission_event(&cmd, account, None, at);
            let proof = DerivativeAdmission::new(&risk, &order, funding(20), at).unwrap();
            journal.admit_derivative(order.clone(), proof).unwrap();
            let venue = format!("venue-{}", cmd.client_order_id);
            journal
                .observe(BrokerOrderObservation {
                    request_id: cmd.command_id,
                    venue_order_id: venue.clone(),
                    status: BrokerOrderStatus::New,
                    lots_requested: 2,
                    lots_executed: 0,
                    actual_commission: None,
                    stages: vec![],
                    observed_at: at,
                    order_date: Some(at),
                })
                .unwrap();
            native.apply(OrderEventAny::Submitted(event)).unwrap();
            native
                .apply(TestOrderEventStubs::accepted(
                    &native,
                    account,
                    VenueOrderId::from(venue.as_str()),
                ))
                .unwrap();

            if orders.is_empty() {
                let copy = dir.path().join("day-preview.jsonl");
                std::fs::copy(&path, &copy).unwrap();
                let mut owner =
                    SandboxOrderClient::reopen(&copy, "account", "fixture".into(), 1).unwrap();
                owner.derivative_mode = DerivativeMode::DayAndIoc;
                owner.derivative_risk = Some(risk.clone());
                let client = ClientId::from("TBANK");
                let cache_for = |route| {
                    let mut cache = Cache::default();
                    let balance = AccountBalance::new(
                        Money::from("100 RUB"),
                        Money::from("25 RUB"),
                        Money::from("75 RUB"),
                    );
                    cache
                        .add_account(AccountAny::from(AccountState::new(
                            account,
                            AccountType::Margin,
                            vec![balance],
                            vec![],
                            true,
                            UUID4::new(),
                            at,
                            at,
                            Some(Currency::RUB()),
                        )))
                        .unwrap();
                    cache.add_client_account(client, account);
                    cache.set_strategy_oms_type(cmd.strategy_id, OmsType::Netting);
                    let mut peer = OrderAny::try_from(native.init_event().clone()).unwrap();
                    peer.apply(OrderEventAny::Submitted(event)).unwrap();
                    let OrderEventAny::Accepted(mut accepted) = TestOrderEventStubs::accepted(
                        &peer,
                        account,
                        VenueOrderId::from(venue.as_str()),
                    ) else {
                        unreachable!()
                    };
                    accepted.ts_event = at;
                    accepted.ts_init = at;
                    peer.apply(OrderEventAny::Accepted(accepted)).unwrap();
                    cache.add_order(peer, None, Some(route), false).unwrap();
                    cache
                };
                let check = |cache: &Cache, id, tif| {
                    let next = OrderTestBuilder::new(OrderType::Limit)
                        .instrument_id(id)
                        .client_order_id(ClientOrderId::from("DAY-NEXT"))
                        .side(OrderSide::Buy)
                        .time_in_force(tif)
                        .quantity(Quantity::from(10))
                        .price(Price::from("100.00"))
                        .ts_init(at)
                        .build();
                    submission::check_direct_contract(
                        cache,
                        &next,
                        &owner,
                        client,
                        account,
                        scope.instruments(),
                        at,
                    )
                };
                let cache = cache_for(client);
                check(&cache, premium.instrument, TimeInForce::Day).unwrap();
                assert!(check(&cache, points.instrument, TimeInForce::Day).is_err());
                assert!(check(&cache, premium.instrument, TimeInForce::Ioc).is_err());
                assert!(
                    check(
                        &cache_for(ClientId::from("OTHER")),
                        premium.instrument,
                        TimeInForce::Day
                    )
                    .is_err()
                );
                assert_eq!(std::fs::read(&path).unwrap(), std::fs::read(&copy).unwrap());
            }
            orders.push((order, native, item, terms));
        }
        let index = usize::from(target_family == InstrumentFamily::Option);
        let (old, cached, item, terms) = &orders[index];
        let peer = orders[1 - index].0.request_id();
        let target = old.request_id();
        let revision = UUID4::new();
        let mut command = ModifyOrder::new(
            cached.trader_id(),
            Some(ClientId::from("TBANK")),
            cached.strategy_id(),
            cached.instrument_id(),
            cached.client_order_id(),
            cached.venue_order_id(),
            Some(Quantity::from(30)),
            Some(Price::from("99.00")),
            None,
            revision,
            at,
            None,
            None,
            None,
        );
        let increase = old
            .prepare_replacement(&command, cached, item, terms, at, 100)
            .unwrap();
        assert!(
            journal
                .verify_derivative_replacement_group(target, &increase)
                .is_err()
        );
        command.quantity = Some(Quantity::from(10));
        let revised = old
            .prepare_replacement(&command, cached, item, terms, at, 100)
            .unwrap();
        let proof = |projected| {
            DerivativeAdmission::for_replacement(
                &risk,
                &revised,
                funding(projected),
                at,
                target,
                old,
            )
            .unwrap()
        };
        let prior = std::fs::read(&path).unwrap();
        assert!(
            journal
                .verify_derivative_replacement_group(peer, &revised)
                .is_err()
        );
        assert!(
            journal
                .admit_derivative_replace(target, revised.clone(), None, proof(20))
                .is_err()
        );
        assert_eq!(std::fs::read(&path).unwrap(), prior);
        let valid = proof(10);
        journal
            .admit_derivative_replace(target, revised, None, valid)
            .unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, "account").unwrap();
        scope.check_contract_pending(&journal).unwrap();
        assert_eq!(journal.unconfirmed_replacement(), Some(revision));
        let mut observed = journal.latest(target).unwrap().clone();
        observed.status = BrokerOrderStatus::Cancelled;
        journal.observe(observed.clone()).unwrap();
        observed.request_id = revision;
        observed.venue_order_id = "revised".into();
        observed.lots_requested = 1;
        observed.status = BrokerOrderStatus::New;
        journal.observe(observed).unwrap();
        journal.confirm_replace(revision).unwrap();
        drop(journal);

        let owner = SandboxOrderClient::reopen_class(
            &path,
            "account",
            "fixture".into(),
            10,
            Arc::clone(&scope.book),
        )
        .unwrap();
        let journal = owner.journal();
        scope.check_contract_pending(journal).unwrap();
        assert_eq!(journal.pending().len(), 2);
        assert!(journal.pending().contains(&peer));
        let mut native = cached.clone();
        let changes = retained_replacement_updates(journal, revision, &native).unwrap();
        assert_eq!(changes.len(), 1);
        let check = |order: &OrderAny| {
            scope.validate_derivative_cancels(
                &owner,
                &HashMap::from([(order.client_order_id(), order.clone())]),
                clock(),
            )
        };
        assert!(check(&native).is_err());
        native.apply(changes[0].clone()).unwrap();
        assert_eq!(native.quantity(), Quantity::from(10));
        assert_eq!(native.price(), Some(Price::from("99.00")));
        check(&native).unwrap();
        check(&orders[1 - index].1).unwrap();
    }

    #[rstest::rstest]
    fn derivative_cancel_checks_every_contract_strategy_and_venue() {
        let (profile, _, _) = crate::production_risk::tests::setup();
        let cmd = CancelOrder::new(
            TraderId::from("TESTER-001"),
            None,
            profile.strategy_id,
            InstrumentId::from("TEST.MOEX"),
            ClientOrderId::from("O-001"),
            Some(VenueOrderId::from("V-001")),
            UUID4::new(),
            clock(),
            None,
            None,
            None,
        );
        let check = |commands: &[CancelOrder]| {
            ClassExecutionClient::check_cancel_profile(&profile, commands)
        };
        check(std::slice::from_ref(&cmd)).unwrap();
        let mut other = cmd.clone();
        other.instrument_id = InstrumentId::from("OPTION.MOEX");
        assert!(check(&[cmd.clone(), other]).is_err());
        let mut other = cmd.clone();
        other.strategy_id = StrategyId::from("OTHER-001");
        assert!(check(&[other]).is_err());
        let mut missing = cmd;
        missing.venue_order_id = None;
        assert!(check(&[missing]).is_err());
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    #[tokio::test]
    async fn mixed_sandbox_contracts_are_read_only_and_require_unique_identities(
        #[case] reverse: bool,
    ) {
        use nautilus_model::{
            enums::{OrderType, TimeInForce},
            orders::OrderTestBuilder,
            types::{Price, Quantity},
        };

        let (mut future, dated) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let mut option = future.clone();
        let other = InstrumentId::from("OPTION.MOEX");
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.mapping.instrument = other;
        option.manifest.mapping.uid = "option".into();
        option.manifest.position_uid = "option-position".into();
        option.terms_id = "option-terms".into();
        let mut premium = dated.clone();
        premium.instrument = other;
        premium.id = option.terms_id.clone();
        let mut instruments = vec![future, option];
        if reverse {
            instruments.reverse();
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("contracts.journal");
        let mut journal = crate::order_journal::OrderJournal::create(&path, "account").unwrap();
        journal
            .admit_submit(crate::orders::tests::prepared())
            .unwrap();
        drop(journal);
        let mut config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments,
            },
            terms: vec![dated, premium],
            max_age_ns: 100,
        };
        let id = ClientId::from("TBANK_SANDBOX_EXECUTION");
        let error = config.refresh_derivative_state(id).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("working orders require single-contract recovery")
        );
        let empty = dir.path().join("empty.journal");
        crate::order_journal::OrderJournal::create(&empty, "account").unwrap();
        config.reconciliation.journal_path = empty;
        let client = ClassExecutionClient::new(
            id,
            TraderId::from("TESTER-001"),
            CacheView::new(Rc::new(RefCell::new(Cache::default()))),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        assert!(client.submission_disabled());
        assert_eq!(client.scope.account_type(), AccountType::Margin);
        assert!(client.scope.multiple_contracts());

        for item in &config.reconciliation.instruments {
            let id = item.manifest.mapping.instrument;
            assert!(client.provides_bulk_position_coverage(id));
            assert!(!client.supports_deferred_cash_fill(id));
            assert!(!client.supports_deferred_margin_option_fill(id));
        }
        assert!(client.deferred_futures_fill_instrument().is_none());
        let (profile, _, _) = crate::production_risk::tests::setup();
        let future = InstrumentId::from("TEST.MOEX");
        let risk = crate::production_risk::ProductionDerivativeRisk {
            profile,
            max_short_units: HashMap::from([(future, 20)]),
            max_batch_debit_rub_nanos: 100,
            min_free_rub_nanos: 0,
        };
        let guarded = config.clone().with_derivative_risk(risk.clone()).unwrap();
        let combined = guarded.clone().with_derivative_day_and_ioc().unwrap();
        assert!(combined.clone().with_derivative_day().is_err());
        assert!(combined.clone().with_derivative_ioc().is_err());
        assert!(combined.clone().with_derivative_cancellation().is_err());
        assert!(
            crate::execution_client::with_order_list_age(Box::new(combined.clone()), 0).is_err()
        );
        let day = guarded.clone().with_derivative_day().unwrap();
        assert!(day.clone().with_derivative_ioc().is_err());
        assert!(day.clone().with_derivative_cancellation().is_err());
        assert!(
            crate::execution_client::with_order_list_age(Box::new(day.clone()), 120_000_000_001)
                .is_err()
        );
        let cancellation = guarded.clone().with_derivative_cancellation().unwrap();
        assert!(cancellation.clone().with_derivative_day().is_err());
        assert!(cancellation.clone().with_derivative_ioc().is_err());
        assert!(
            crate::execution_client::with_order_list_age(Box::new(cancellation), 1_000_000_000)
                .is_err()
        );
        let client = client
            .with_order_policy(
                None,
                Some(risk.clone()),
                DerivativeMode::CancelOnly,
                true,
                None,
            )
            .unwrap();
        assert!(client.submission_disabled());
        assert!(!client.supports_deferred_futures_fill(future));
        assert!(!client.supports_deferred_margin_option_fill(other));
        assert!(
            client
                .owner()
                .unwrap()
                .try_lock()
                .unwrap()
                .derivative_risk
                .is_none()
        );
        drop(client);

        for policy in [day, combined] {
            use nautilus_common::factories::ExecutionClientFactory;

            let timed =
                crate::execution_client::with_order_list_age(Box::new(policy), 60_000_000_000)
                    .unwrap();
            crate::execution_client::TBankSandboxExecutionFactory
                .create(
                    TraderId::from("TESTER-001"),
                    "TBANK",
                    timed.as_ref(),
                    CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                    Rc::new(RefCell::new(VirtualClock::new())),
                )
                .unwrap();
        }

        let client = ClassExecutionClient::new(
            id,
            TraderId::from("TESTER-001"),
            CacheView::new(Rc::new(RefCell::new(Cache::default()))),
            Rc::new(RefCell::new(VirtualClock::new())),
            ClassMode::Sandbox(&config),
        )
        .unwrap();
        let policy = guarded.with_derivative_ioc().unwrap();
        assert!(policy.clone().with_derivative_cancellation().is_err());
        assert!(
            crate::execution_client::with_order_list_age(Box::new(policy), 1_000_000_000).is_err()
        );
        let client = client
            .with_order_policy(None, Some(risk.clone()), DerivativeMode::Ioc, true, None)
            .unwrap();
        assert!(!client.submission_disabled());
        assert!(client.deferred_futures_fill_instrument().is_none());
        assert!(!client.supports_deferred_futures_fill(future));

        for (tif, list) in [
            (TimeInForce::Day, false),
            (TimeInForce::Fok, false),
            (TimeInForce::Ioc, true),
            (TimeInForce::Ioc, false),
        ] {
            let order = OrderTestBuilder::new(OrderType::Limit)
                .instrument_id(other)
                .side(OrderSide::Buy)
                .time_in_force(tif)
                .quantity(Quantity::from(10))
                .price(Price::from("100.00"))
                .build();
            let cmd = SubmitOrder::from_order(
                &order,
                order.trader_id(),
                Some(id),
                None,
                UUID4::new(),
                11.into(),
            );
            let err = client.submit_commands(vec![cmd], list).unwrap_err();
            if tif == TimeInForce::Ioc && !list {
                assert_eq!(err.to_string(), "class command lane unavailable");
            } else {
                assert!(err.to_string().contains("standalone IOC"));
            }
        }

        for (id, cap) in [(future, Some(2)), (other, None)] {
            let selected = client.scope.select(id).unwrap();
            assert_eq!(selected.instrument(), id);
            assert_eq!(selected.instruments().len(), 2);
            assert_eq!(selected.account_type(), AccountType::Margin);
            assert!(selected.asset_wallet.is_none());
            assert_eq!(risk.short_lots(&selected.verified), cap);
            assert!(!client.supports_deferred_cash_fill(id));
            assert!(!client.supports_deferred_margin_option_fill(id));
        }

        let item = client.scope.listing(other).unwrap();
        let terms = &config.terms[1];
        let lost = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("lost"),
            item,
            terms,
            OrderSide::Buy,
            OrderInstruction::LimitIoc,
            Decimal::from(20),
            Some(Decimal::new(10025, 2)),
            11.into(),
            5,
        )
        .unwrap();
        let recovery = dir.path().join("lost.journal");
        let mut journal = crate::order_journal::OrderJournal::create(&recovery, "account").unwrap();
        journal.admit_submit(lost.clone()).unwrap();
        drop(journal);
        let reopened = crate::order_journal::OrderJournal::reopen(&recovery, "account").unwrap();
        client.scope.check_class_journal(&reopened).unwrap();
        assert_eq!(reopened.pending(), vec![lost.request_id()]);

        let listings = &mut config.reconciliation.instruments;
        listings[1].manifest.position_uid = listings[0].manifest.position_uid.clone();
        assert!(ClassScope::validate_sandbox_scope(listings).is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    #[tokio::test]
    async fn derivative_disposal_retains_journal_only_for_outstanding_workers(
        #[case] family: InstrumentFamily,
    ) {
        let (mut item, dated) = crate::orders::tests::fixture();
        item.manifest.family = family;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sandbox.jsonl");
        crate::order_journal::OrderJournal::create(&path, "account").unwrap();
        let config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item],
            },
            terms: vec![dated],
            max_age_ns: 100,
        };
        let open = || {
            ClassExecutionClient::new(
                ClientId::from("TBANK"),
                TraderId::from("TESTER-001"),
                CacheView::new(Rc::new(RefCell::new(Cache::default()))),
                Rc::new(RefCell::new(VirtualClock::new())),
                ClassMode::Sandbox(&config),
            )
        };
        let mut client = open().unwrap();
        let opening = |account_id| {
            let mut state = nautilus_model::events::account::stubs::margin_account_state();
            state.account_id = account_id;
            ExecutionStartupAccount {
                account: AccountAny::Margin(MarginAccount::new(state, false)),
                instruments: Vec::new(),
                positions: Vec::new(),
            }
        };
        client.connected = true;
        client.startup = Some(opening(client.account));
        assert!(client.startup_account().is_some());
        client.stop().unwrap();
        assert!(client.startup_account().is_none());
        assert!(open().is_err());
        let worker = Arc::clone(client.owner().unwrap());
        client.dispose().unwrap();
        assert!(open().is_err());
        drop(worker);
        let mut next = open().unwrap();
        next.connected = true;
        next.startup = Some(opening(next.account));
        next.disconnect().await.unwrap();
        assert!(next.startup_account().is_none());
        assert!(client.start().is_err());
        assert!(client.connect().await.is_err());
        client.dispose().unwrap();
        assert!(open().is_err());
        next.dispose().unwrap();
        assert!(open().is_ok());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    #[tokio::test]
    async fn current_derivative_rejects_foreign_or_unanchored_journal_before_io(
        #[case] family: InstrumentFamily,
    ) {
        let (mut item, mut dated) = crate::orders::tests::fixture();
        item.manifest.family = family;
        if family == InstrumentFamily::Future {
            dated.money.quotation = QuoteConvention::Points {
                tick_value: Decimal::ONE,
            };
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sandbox.jsonl");
        let mut journal = crate::order_journal::OrderJournal::create(&path, "account").unwrap();
        journal
            .admit_submit(
                PreparedOrder::prepare(
                    "account",
                    UUID4::new(),
                    ClientOrderId::from("client"),
                    &item,
                    &dated,
                    OrderSide::Buy,
                    OrderInstruction::LimitDay,
                    Decimal::from(20),
                    Some(Decimal::new(10025, 2)),
                    11.into(),
                    5,
                )
                .unwrap(),
            )
            .unwrap();
        drop(journal);
        let original = std::fs::read(&path).unwrap();
        let mut config = TBankSandboxExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".into(),
                journal_path: path.clone(),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item],
            },
            terms: vec![dated],
            max_age_ns: 100,
        };
        let client = ClientId::from("TBANK_SANDBOX_EXECUTION");
        let error = config.refresh_derivative_state(client).await.unwrap_err();
        assert!(error.to_string().contains("missing opening class baseline"));
        config.reconciliation.instruments[0].manifest.family = if family == InstrumentFamily::Future
        {
            InstrumentFamily::Option
        } else {
            InstrumentFamily::Future
        };
        let error = config.refresh_derivative_state(client).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("class journal outside configured instrument scope")
        );
        config.reconciliation.instruments[0].manifest.family = family;
        config.reconciliation.instruments[0].manifest.mapping.uid = "other".into();
        let error = config.refresh_derivative_state(client).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("class journal outside configured instrument scope")
        );
        config.reconciliation.instruments[0].manifest.family = InstrumentFamily::Share;
        let error = config.refresh_derivative_state(client).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("expected one sandbox derivative")
        );
        assert_eq!(std::fs::read(path).unwrap(), original);
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    #[tokio::test]
    async fn production_derivative_factory_rejects_trading_and_cross_account_journals(
        #[case] family: InstrumentFamily,
    ) {
        let (mut item, dated) = crate::orders::tests::fixture();
        item.manifest.family = family;
        let instrument = item.manifest.mapping.instrument;
        let dir = tempfile::tempdir().unwrap();
        let mut config = TBankProductionExecutionConfig {
            reconciliation: TBankReconciliationConfig {
                broker_account: "account".into(),
                token: "test-token".into(),
                journal_path: dir.path().join("production.jsonl"),
                timeout_secs: 1,
                max_operation_pages: 1,
                instruments: vec![item],
            },
            terms: vec![dated],
            max_age_ns: 100,
            instrument,
            additional_instruments: Vec::new(),
        };
        config.create_journal().unwrap();
        let trader = TraderId::from("TESTER-001");
        let cache = || CacheView::new(Rc::new(RefCell::new(Cache::default())));
        let clock = || Rc::new(RefCell::new(VirtualClock::new()));
        let create = |config: &dyn ClientConfig| {
            TBankProductionExecutionFactory.create(trader, "TBANK", config, cache(), clock())
        };
        let client = create(&config).unwrap();
        assert_eq!(
            client.account_id(),
            Environment::Production.account_id("account").unwrap()
        );
        assert!(client.provides_bulk_position_coverage(instrument));
        assert!(!client.supports_deferred_cash_fill(instrument));
        assert!(client.deferred_futures_fill_instrument().is_none());
        assert!(!client.supports_deferred_futures_fill(instrument));
        assert!(!client.supports_deferred_margin_option_fill(instrument));
        assert!(!client.settles_contract_expirations());
        assert!(config.derivative_observer().is_err());
        drop(client);
        let client = ClassExecutionClient::new(
            ClientId::from("TBANK"),
            trader,
            cache(),
            clock(),
            ClassMode::ProductionDerivative(&config),
        )
        .unwrap();
        assert!(
            client
                .submit_commands(Vec::new(), false)
                .unwrap_err()
                .to_string()
                .contains("read-only")
        );
        drop(client);
        assert_eq!(
            config
                .recover_derivative_fills()
                .await
                .unwrap_err()
                .to_string(),
            "expected one retained production contract"
        );
        let single = GenerateOrderStatusReport::new(
            UUID4::new(),
            10.into(),
            Some(instrument),
            None,
            Some(VenueOrderId::from("unknown")),
            None,
            None,
            None,
        );
        let batch = GenerateOrderStatusReports::new(
            UUID4::new(),
            10.into(),
            false,
            Some(instrument),
            None,
            None,
            None,
            None,
            None,
        );

        let positions = GeneratePositionStatusReports::new(
            UUID4::new(),
            10.into(),
            Some(instrument),
            None,
            None,
            None,
            None,
            None,
        );

        for error in [
            config
                .derivative_position_status_reports(&positions)
                .await
                .unwrap_err(),
            config
                .opening_order_status_report(&single)
                .await
                .unwrap_err(),
            config
                .opening_order_status_reports(&batch)
                .await
                .unwrap_err(),
        ] {
            assert_eq!(error.to_string(), "verified opening history missing");
        }
        let (profile, _, _) = crate::production_risk::tests::setup();
        assert!(create(config.clone().with_risk(profile).as_ref()).is_err());
        config.reconciliation.broker_account = "other".into();
        assert!(create(&config).is_err());
        config.reconciliation.broker_account = "account".into();
        config.additional_instruments.push(instrument);
        assert!(create(&config).is_err());

        let mut peer = config.reconciliation.instruments[0].clone();
        let other = "OTHER.MOEX".parse().unwrap();
        peer.manifest.family = if family == InstrumentFamily::Future {
            InstrumentFamily::Option
        } else {
            InstrumentFamily::Future
        };
        peer.manifest.mapping.instrument = other;
        peer.manifest.mapping.uid = "peer".into();
        peer.manifest.position_uid = "peer-position".into();
        peer.terms_id = "peer-terms".into();
        let mut terms = config.terms[0].clone();
        terms.instrument = other;
        terms.id = peer.terms_id.clone();
        config.terms.push(terms);
        config.reconciliation.instruments.insert(0, peer);
        config.additional_instruments.clear();
        assert!(create(&config).is_err());
        assert!(config.derivative_scope().is_err());
        config.additional_instruments.push(other);
        assert!(ClassScope::validate_instruments(&config.reconciliation.instruments).is_err());
        let scope = config.derivative_scope().unwrap();
        assert_eq!(scope.instrument(), instrument);
        assert_eq!(
            scope.instruments()[0].manifest.mapping.instrument,
            instrument
        );
        let client = create(&config).unwrap();
        for id in [instrument, other] {
            assert!(client.provides_bulk_position_coverage(id));
            assert!(!client.supports_deferred_cash_fill(id));
            assert!(!client.supports_deferred_margin_option_fill(id));
        }
        assert!(!client.settles_contract_expirations());
        drop(client);
        let (profile, _, _) = crate::production_risk::tests::setup();
        assert!(create(config.clone().with_risk(profile).as_ref()).is_err());
        for family in [
            InstrumentFamily::Share,
            InstrumentFamily::Fund,
            InstrumentFamily::Bond,
        ] {
            let mut mixed = config.clone();
            mixed.reconciliation.instruments[0].manifest.family = family;
            assert!(mixed.equity_order_scope().is_empty());
            let client = create(&mixed).unwrap();
            assert!(client.provides_bulk_position_coverage(other));
            assert!(!client.supports_deferred_cash_fill(other));
            assert!(client.requires_authoritative_fills());
            assert_eq!(
                client.reports_bond_settlement(other),
                family == InstrumentFamily::Bond
            );
            assert!(client.reported_bond_instruments().is_empty());
            drop(client);
            let (risk, _, _) = crate::production_risk::tests::setup();
            assert!(create(mixed.clone().with_risk(risk).as_ref()).is_err());
            mixed.instrument = other;
            mixed.additional_instruments = vec![instrument];
            assert!(mixed.derivative_scope().is_err());
        }
        config.instrument = other;
        config.additional_instruments = vec![instrument];
        assert!(create(&config).is_err());
    }
}

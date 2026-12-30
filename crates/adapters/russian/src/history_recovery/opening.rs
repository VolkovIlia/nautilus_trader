//! Immutable broker order terms alongside opening executions.

use super::*;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OpeningTerms {
    pub(super) family: InstrumentFamily,
    pub(super) uid: String,
    pub(super) position_uid: String,
    pub(super) lot_size: u32,
    pub(crate) requested_units: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    confirmed: Option<ConfirmedOrder>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfirmedOrder {
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    partial: bool,
    time_in_force: Option<TimeInForce>,
    limit_nanos: Option<i128>,
}

impl HistoricalSpotOrder {
    // A stopped legacy journal lacks listing terms. Check the execution evidence
    // without treating the ratio of units to lots as an authorized trading grid.
    pub(crate) fn observed_request(
        &self,
        execution: &HistoricalSpotExecution,
        raw: &Value,
    ) -> anyhow::Result<String> {
        crate::accounts::ListingEvidence::deserialize(raw)?
            .check_legacy_symbol(execution.instrument_id)?;
        let state = OrderState::deserialize(raw)?;
        let direction = match execution.side {
            OrderSide::Buy => "ORDER_DIRECTION_BUY",
            OrderSide::Sell => "ORDER_DIRECTION_SELL",
        };
        let kind = match self.order_type {
            OrderType::Limit => "ORDER_TYPE_LIMIT",
            OrderType::Market => "ORDER_TYPE_MARKET",
            _ => anyhow::bail!("unsupported historical order type"),
        };
        anyhow::ensure!(
            execution.contract.is_none()
                && !state.instrument_uid.trim().is_empty()
                && state.order_id == execution.operation_id
                && state.order_id == self.venue_order_id.as_str()
                && state.order_type == kind
                && state.direction == direction
                && try_datetime_to_unix_nanos(state.order_date)? == self.placed_at
                && matches!(
                    state.execution_report_status.as_str(),
                    "EXECUTION_REPORT_STATUS_FILL" | "EXECUTION_REPORT_STATUS_CANCELLED"
                )
                && ClientOrderId::new_checked(&state.order_request_id).is_ok(),
            "unconfirmed historical order identity"
        );
        let stages = state
            .stages
            .as_ref()
            .context("production historical order stages missing")?;
        anyhow::ensure!(
            !stages.is_empty() && stages.len() == execution.trades.len(),
            "historical order stages are incomplete"
        );
        let mut matched = HashSet::new();
        let mut units_per_lot = None;
        let mut stage_lots = 0_i64;
        let mut notional = 0_i128;
        let mut points = None;

        for stage in stages {
            let trade = execution
                .trades
                .iter()
                .find(|row| row.id == stage.trade_id)
                .context("unexpected historical order stage")?;
            let quantity = integer(&stage.quantity)?;
            anyhow::ensure!(
                quantity > 0 && trade.units > 0 && trade.units % quantity == 0,
                "invalid historical stage quantity"
            );
            let ratio = trade.units / quantity;
            anyhow::ensure!(
                *units_per_lot.get_or_insert(ratio) == ratio,
                "inconsistent historical stage quantities"
            );
            stage_lots = stage_lots
                .checked_add(quantity)
                .context("stage lot overflow")?;
            let in_points = stage.price.currency.eq_ignore_ascii_case("pt.");
            let price = if in_points {
                stage.price.value.decimal()?.mantissa()
            } else {
                stage.price.rub_nanos(false)?
            };

            // RUB bond stages reconcile to the retained clean cash below.
            let cash_bond = execution.bond_cash.is_some() && !in_points;
            anyhow::ensure!(
                price > 0
                    && *points.get_or_insert(in_points) == in_points
                    && (!in_points || execution.bond_cash.is_some())
                    && (cash_bond || price == trade.price_nanos),
                "historical stage price changed"
            );
            anyhow::ensure!(
                matched.insert(stage.trade_id)
                    && crate::orders::operation_trade_time_matches(
                        trade.at,
                        try_datetime_to_unix_nanos(stage.execution_time)?,
                        true,
                    ),
                "historical trade identity changed"
            );
            notional = price
                .checked_mul(i128::from(trade.units))
                .and_then(|amount| notional.checked_add(amount))
                .context("historical stage amount overflow")?;
        }
        let (lots, _) = state.checked_totals(execution, notional)?;
        anyhow::ensure!(stage_lots == lots, "historical stage lots disagree");

        if let Some(bond) = execution.bond_cash
            && points == Some(false)
        {
            anyhow::ensure!(
                notional == bond.clean_nanos,
                "historical bond stage cash changed"
            );
        }
        Ok(state.order_request_id)
    }
}

impl ReconciledSpotHistory {
    pub(crate) fn verify_legacy_order_identities(&self, current: &Self) -> anyhow::Result<()> {
        let mut changed = Vec::new();

        for (operation, saved) in &self.orders {
            let fresh = current
                .orders
                .get(operation)
                .context("missing legacy broker order")?;
            anyhow::ensure!(
                fresh.venue_order_id == saved.venue_order_id
                    && fresh.order_type == saved.order_type
                    && fresh.placed_at == saved.placed_at,
                "legacy exchange order identity, type or placement changed"
            );

            if fresh.request_id != saved.request_id {
                changed.push(saved.venue_order_id);
            }
        }

        if !changed.is_empty() {
            changed.sort_unstable();
            return Err(LegacyRequestConflict {
                venues: changed,
                total: self.orders.len(),
            }
            .into());
        }
        Ok(())
    }

    // Restore only terms that the broker previously confirmed for this
    // exact order. The current cash, trades and quantities stay authoritative.
    // Consume the fresh cut so a conflict cannot expose a partial merge.
    pub(crate) fn with_retained_spot_terms(mut self, baseline: &Self) -> anyhow::Result<Self> {
        anyhow::ensure!(
            baseline.account == self.account
                && baseline.opened_at == self.opened_at
                && baseline.as_of <= self.as_of
                && baseline.contract_postings.is_none()
                && self.contract_postings.is_none(),
            "opening account or history scope changed"
        );
        baseline.validate_opening_orders()?;
        let count = self.executions.len();
        let mut current: HashMap<_, _> = self
            .executions
            .iter_mut()
            .map(|row| (row.operation_id.clone(), row))
            .collect();
        anyhow::ensure!(current.len() == count, "duplicate opening operation");

        for prior in &baseline.executions {
            let id = &prior.operation_id;
            let fresh = current
                .remove(id)
                .context("missing retained opening execution")?;
            let order = self
                .orders
                .get(id)
                .context("missing refreshed opening order")?;
            anyhow::ensure!(
                prior.matches_opening(fresh, false),
                "retained opening execution changed"
            );
            anyhow::ensure!(
                baseline.orders.get(id) == Some(order),
                ClientConnectionIssue::OpeningOrderIdentityChanged
            );
            let Some(saved) = prior
                .opening
                .as_ref()
                .and_then(|terms| terms.confirmed.as_ref())
            else {
                continue;
            };
            let observed = fresh
                .opening
                .as_mut()
                .and_then(|terms| terms.confirmed.as_mut())
                .context("missing terminal opening observation")?;
            anyhow::ensure!(
                !saved.partial && !observed.partial,
                "active order in opening history"
            );
            observed.merge_terms(saved.time_in_force, saved.limit_nanos)?;
        }
        self.validate_opening_orders()?;
        Ok(self)
    }
}

impl ConfirmedOrder {
    fn merge_terms(
        &mut self,
        duration: Option<TimeInForce>,
        limit: Option<i128>,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.time_in_force.zip(duration).is_none_or(|(a, b)| a == b)
                && self.limit_nanos.zip(limit).is_none_or(|(a, b)| a == b),
            "retained price or duration disagrees with opening order"
        );
        self.time_in_force = self.time_in_force.or(duration);
        self.limit_nanos = self.limit_nanos.or(limit);
        Ok(())
    }
}

impl HistoricalSpotExecution {
    // Operations-only cuts cannot supply order terms. Compare those terms on
    // every full read, allowing only legacy journals to lack the original.
    pub(crate) fn matches_opening(&self, fresh: &Self, full: bool) -> bool {
        if self == fresh {
            return true;
        }
        let mut current = fresh.clone();

        if let Some(prior) = &self.opening {
            if let Some(next) = &mut current.opening
                && (!full || prior.confirmed.is_none())
            {
                next.confirmed.clone_from(&prior.confirmed);
            }
        } else {
            current.opening = None;
        }
        self == &current
    }

    pub(crate) fn confirm_opening(
        &mut self,
        order: &HistoricalSpotOrder,
        item: &VerifiedInstrument,
        state: &Value,
    ) -> anyhow::Result<()> {
        self.confirm_opening_with_quotes(order, item, state, None)
    }

    pub(crate) fn confirm_opening_with_quotes(
        &mut self,
        order: &HistoricalSpotOrder,
        item: &VerifiedInstrument,
        state: &Value,
        quotes: Option<ReportedBondQuotes<'_>>,
    ) -> anyhow::Result<()> {
        let mut terms = self
            .opening
            .clone()
            .context("missing opening operation terms")?;
        terms.confirm_state(self, order, item, state, false, quotes)?;
        self.opening = Some(terms);
        Ok(())
    }
}

impl OpeningTerms {
    pub(super) fn new(item: &VerifiedInstrument, requested_units: i64) -> Self {
        let manifest = &item.manifest;
        Self {
            family: manifest.family,
            uid: manifest.mapping.uid.clone(),
            position_uid: manifest.position_uid.clone(),
            lot_size: manifest.mapping.lot_size,
            requested_units,
            confirmed: None,
        }
    }

    fn filled(execution: &HistoricalSpotExecution) -> anyhow::Result<i64> {
        execution
            .trades
            .iter()
            .try_fold(0_i64, |sum, trade| sum.checked_add(trade.units))
            .context("opening order quantity overflow")
    }

    pub(super) fn validate(
        &self,
        execution: &HistoricalSpotExecution,
        order: &HistoricalSpotOrder,
    ) -> anyhow::Result<()> {
        let Some(state) = &self.confirmed else {
            return Ok(());
        };
        let filled = Self::filled(execution)?;
        let lot = i64::from(self.lot_size);
        anyhow::ensure!(
            lot > 0
                && filled > 0
                && filled <= self.requested_units
                && filled % lot == 0
                && self.requested_units % lot == 0,
            "opening order quantity mismatch"
        );

        anyhow::ensure!(
            matches!(
                (order.order_type, state.time_in_force),
                (OrderType::Market, Some(TimeInForce::Day))
                    | (
                        OrderType::Limit,
                        None | Some(TimeInForce::Day | TimeInForce::Ioc | TimeInForce::Fok)
                    )
            ) && (state.time_in_force != Some(TimeInForce::Fok) || filled == self.requested_units),
            "opening order time in force unavailable or inconsistent"
        );

        if let Some(nanos) = state.limit_nanos {
            anyhow::ensure!(
                order.order_type == OrderType::Limit
                    && (nanos > 0 || self.family == InstrumentFamily::Future)
                    && execution.trades.iter().all(|trade| match execution.side {
                        OrderSide::Buy => trade.price_nanos <= nanos,
                        OrderSide::Sell => trade.price_nanos >= nanos,
                    }),
                "opening limit price disagrees with execution"
            );
        }
        Ok(())
    }

    pub(super) fn confirm(
        &mut self,
        execution: &HistoricalSpotExecution,
        order: &HistoricalSpotOrder,
        verified: &VerifiedInstrument,
        state: &Value,
    ) -> anyhow::Result<()> {
        self.confirm_state(execution, order, verified, state, false, None)
    }

    pub(super) fn confirm_state(
        &mut self,
        execution: &HistoricalSpotExecution,
        order: &HistoricalSpotOrder,
        verified: &VerifiedInstrument,
        state: &Value,
        partial: bool,
        quotes: Option<ReportedBondQuotes<'_>>,
    ) -> anyhow::Result<()> {
        let mapping = &verified.manifest.mapping;
        let units = |field: &str| -> anyhow::Result<i64> {
            integer(&state[field])?
                .checked_mul(i64::from(mapping.lot_size))
                .context("opening order quantity overflow")
        };
        let filled = Self::filled(execution)?;
        anyhow::ensure!(
            self.requested_units == units("lotsRequested")?
                && filled == units("lotsExecuted")?
                && execution.instrument_id == mapping.instrument,
            "opening order quantity, instrument or timestamp mismatch"
        );
        anyhow::ensure!(
            if partial {
                state["executionReportStatus"] == "EXECUTION_REPORT_STATUS_PARTIALLYFILL"
                    && self.requested_units > filled
                    && state["timeInForce"] == "TIME_IN_FORCE_DAY"
            } else {
                match state["executionReportStatus"].as_str() {
                    Some("EXECUTION_REPORT_STATUS_FILL") => self.requested_units == filled,
                    Some("EXECUTION_REPORT_STATUS_CANCELLED") => self.requested_units > filled,
                    _ => false,
                }
            },
            "inconsistent opening order status"
        );
        anyhow::ensure!(
            state["timeInForce"].is_null() || state["timeInForce"].is_string(),
            "invalid opening time in force type"
        );
        let time_in_force = match (
            order.order_type,
            state.get("timeInForce").and_then(Value::as_str),
        ) {
            (OrderType::Market, None) if state.get("timeInForce").is_none() => {
                Some(TimeInForce::Day)
            }
            (OrderType::Market | OrderType::Limit, Some("TIME_IN_FORCE_DAY")) => {
                Some(TimeInForce::Day)
            }
            (OrderType::Limit, Some("TIME_IN_FORCE_FILL_AND_KILL")) => Some(TimeInForce::Ioc),
            (OrderType::Limit, Some("TIME_IN_FORCE_FILL_OR_KILL")) => Some(TimeInForce::Fok),
            (OrderType::Limit, None | Some("TIME_IN_FORCE_UNSPECIFIED")) => None,
            _ => anyhow::bail!("opening order time in force unavailable or inconsistent"),
        };
        let limit_nanos =
            if order.order_type == OrderType::Limit && !state["initialSecurityPrice"].is_null() {
                let wire = Money::deserialize(&state["initialSecurityPrice"])?;

                if execution.bond_cash.is_some()
                    && verified.requires_reported_bond_quote()
                    && wire.currency.eq_ignore_ascii_case("rub")
                {
                    // A cash bound can be verified without inventing a percentage limit.
                    quotes
                        .context("missing reported limit reports")?
                        .check_reported_limit(verified, execution, wire.rub_nanos(false)?)?;
                    None
                } else {
                    let nanos = if verified.manifest.family == InstrumentFamily::Future {
                        anyhow::ensure!(
                            wire.currency.eq_ignore_ascii_case("pt."),
                            "missing futures point limit"
                        );
                        wire.value.decimal()?.mantissa()
                    } else if execution.bond_cash.is_some() {
                        if wire.currency.eq_ignore_ascii_case("pt.") {
                            wire.value.decimal()?.mantissa()
                        } else {
                            clean_bond_quote(
                                wire.rub_nanos(false)?,
                                verified.production_bond_history_nominal()?,
                            )?
                        }
                    } else {
                        wire.rub_nanos(false)?
                    };
                    Some(nanos)
                }
            } else {
                None
            };
        self.confirmed = Some(ConfirmedOrder {
            partial,
            time_in_force,
            limit_nanos,
        });
        self.validate(execution, order)
    }

    pub(super) fn is_partial(&self) -> bool {
        self.confirmed.as_ref().is_some_and(|state| state.partial)
    }

    pub(super) fn verify_local_limit(
        &self,
        order: &crate::orders::PreparedOrder,
        partial: bool,
    ) -> anyhow::Result<()> {
        let terms = self
            .confirmed
            .as_ref()
            .context("missing verified contract order terms")?;
        let limit = terms.limit_nanos.context("missing broker contract limit")?;
        anyhow::ensure!(
            terms.partial == partial
                && terms.time_in_force == Some(order.instruction().native_type().1)
                && order.native_price() == Some(Decimal::try_from_i128_with_scale(limit, 9)?),
            "executed contract instruction or limit differs from admission"
        );
        Ok(())
    }

    pub(crate) fn report(
        &self,
        account: AccountId,
        execution: &HistoricalSpotExecution,
        order: &HistoricalSpotOrder,
        verified: &VerifiedInstrument,
        observed_at: UnixNanos,
    ) -> anyhow::Result<OrderStatusReport> {
        match self.report_evidence(account, execution, order, verified, observed_at)? {
            OpeningOrderEvidence::Complete(report) => Ok(*report),
            OpeningOrderEvidence::Incomplete {
                missing_time_in_force: true,
                ..
            } => anyhow::bail!("opening order time in force unavailable or inconsistent"),
            OpeningOrderEvidence::Incomplete { .. } => anyhow::bail!("opening limit unavailable"),
        }
    }

    // A verified terminal submission can fill an omitted limit or duration.
    // Keep the broker request ID on the external report and leave both
    // the journal and the original broker observations unchanged.
    pub(crate) fn report_with_journal(
        &self,
        account: AccountId,
        execution: &HistoricalSpotExecution,
        order: &HistoricalSpotOrder,
        verified: &VerifiedInstrument,
        observed_at: UnixNanos,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<OpeningOrderEvidence> {
        let request = order.request_id.parse::<UUID4>().ok();
        let Some(id) = journal.request_for_venue(order.venue_order_id.as_str()) else {
            anyhow::ensure!(
                request.is_none_or(|id| journal.order(id).is_none()),
                "retained request disagrees with opening venue"
            );
            return self.report_evidence(account, execution, order, verified, observed_at);
        };
        let intent = journal.order(id).context("missing retained submission")?;
        let latest = journal.latest(id).context("missing retained observation")?;
        let report = crate::reports::order_report(account, intent, latest)?;
        let filled = Self::filled(execution)?;
        let status = if filled == self.requested_units {
            OrderStatus::Filled
        } else {
            OrderStatus::Canceled
        };
        let production = journal.production_instrument().is_some();
        let environment = if production {
            Environment::Production
        } else {
            Environment::Sandbox
        };
        anyhow::ensure!(
            request == Some(id)
                && environment.account_id(journal.account())? == account
                && intent.account() == journal.account()
                && intent.matches_listing(verified)
                && report.venue_order_id == order.venue_order_id
                && report.venue_order_id.as_str() == execution.operation_id
                && report.instrument_id == execution.instrument_id
                && report.order_side == Some(execution.side)
                && report.order_type == order.order_type
                && report.ts_accepted == order.placed_at
                && report.ts_last <= observed_at
                && report.order_status == status
                && report.quantity.as_decimal() == Decimal::from(self.requested_units)
                && report.filled_qty.as_decimal() == Decimal::from(filled),
            "retained submission disagrees with opening order"
        );
        let mut trades: HashMap<_, _> = execution
            .trades
            .iter()
            .map(|trade| (trade.id, trade))
            .collect();
        anyhow::ensure!(
            trades.len() == execution.trades.len(),
            "duplicate opening trade"
        );
        let facts = journal.spot_execution_facts(account, id, verified)?;

        for fact in facts {
            let trade = trades
                .remove(&fact.trade_id)
                .context("retained trade absent from opening order")?;
            anyhow::ensure!(
                fact.venue_order_id == order.venue_order_id
                    && fact.order_side == execution.side
                    && fact.last_qty.as_decimal() == Decimal::from(trade.units)
                    && fact.last_px.as_decimal()
                        == Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?
                    && crate::orders::operation_trade_time_matches(
                        trade.at,
                        fact.ts_event,
                        production
                    ),
                "retained execution disagrees with opening trade"
            );
        }
        anyhow::ensure!(
            trades.is_empty(),
            "opening trades missing from retained submission"
        );

        if let Some(fee) = latest.actual_commission {
            anyhow::ensure!(
                fee.currency == Currency::RUB() && fee.amount_nanos == execution.commission_nanos,
                "retained commission disagrees with opening order"
            );
        }

        if let Some(costs) = journal.matched_costs(id) {
            let total = costs.costs.iter().try_fold(0_i128, |sum, cost| {
                anyhow::ensure!(
                    cost.commission.currency == Currency::RUB(),
                    "unexpected retained commission currency"
                );
                sum.checked_add(cost.commission.amount_nanos)
                    .context("retained commission overflow")
            })?;
            anyhow::ensure!(
                costs.operation_id == execution.operation_id
                    && costs.bond_cash == execution.bond_cash
                    && total == execution.commission_nanos,
                "retained settlement disagrees with opening order"
            );
        }
        let mut terms = self.clone();
        let confirmed = terms
            .confirmed
            .as_mut()
            .context("missing opening confirmation")?;
        let limit = if let Some(price) = report.price {
            let mut scaled = price.as_decimal();
            scaled.rescale(9);
            anyhow::ensure!(
                scaled.scale() == 9 && scaled == price.as_decimal(),
                "inexact retained price"
            );
            Some(scaled.mantissa())
        } else {
            None
        };
        confirmed.merge_terms(Some(report.time_in_force), limit)?;
        terms.report_evidence(account, execution, order, verified, observed_at)
    }

    pub(crate) fn report_evidence(
        &self,
        account: AccountId,
        execution: &HistoricalSpotExecution,
        order: &HistoricalSpotOrder,
        verified: &VerifiedInstrument,
        observed_at: UnixNanos,
    ) -> anyhow::Result<OpeningOrderEvidence> {
        self.validate(execution, order)?;
        let mapping = &verified.manifest.mapping;
        anyhow::ensure!(
            execution.instrument_id == mapping.instrument
                && self.uid == mapping.uid
                && self.position_uid == verified.manifest.position_uid
                && self.lot_size == mapping.lot_size
                && self.family == verified.manifest.family
                && order.placed_at <= observed_at,
            "opening listing or timestamp mismatch"
        );
        let state = self
            .confirmed
            .as_ref()
            .context("opening order terms unavailable")?;
        anyhow::ensure!(
            !state.partial,
            "active contract cannot be reported as opening inventory"
        );
        let requested_units = self.requested_units;
        let filled = Self::filled(execution)?;
        let status = if filled == requested_units {
            OrderStatus::Filled
        } else {
            OrderStatus::Canceled
        };
        let client = ClientOrderId::new_checked(&order.request_id)?;
        let quantity =
            Quantity::from_decimal_dp(Decimal::from(requested_units), mapping.size_precision)?;
        let filled_qty = Quantity::from_decimal_dp(Decimal::from(filled), mapping.size_precision)?;
        let limit = if let Some(nanos) = state.limit_nanos {
            let quote_nanos = if verified.manifest.family == InstrumentFamily::Currency {
                let asset = crate::accounts::delivery_asset(verified)?;
                let nominal = crate::live_instruments::money(
                    &verified.source["instrument"]["nominal"],
                    asset,
                )?;
                nanos
                    .checked_mul(i128::try_from(nominal).context("invalid delivery quote nominal")?)
                    .context("delivery quote overflow")?
            } else {
                nanos
            };
            let exact = Decimal::try_from_i128_with_scale(quote_nanos, 9)?;
            let price = Price::from_decimal_dp(exact, mapping.price_precision)?;
            anyhow::ensure!(price.as_decimal() == exact, "inexact opening limit");
            if matches!(
                self.family,
                InstrumentFamily::Future | InstrumentFamily::Option
            ) {
                anyhow::ensure!(
                    exact.checked_rem(verified.min_price_increment) == Some(Decimal::ZERO),
                    "historical derivative limit off tick"
                );
            }
            Some(price)
        } else {
            None
        };
        let missing_limit_price = order.order_type == OrderType::Limit && limit.is_none();
        let tif = match state.time_in_force {
            Some(tif) if !missing_limit_price => tif,
            _ => {
                return Ok(OpeningOrderEvidence::Incomplete {
                    missing_time_in_force: state.time_in_force.is_none(),
                    missing_limit_price,
                });
            }
        };
        let mut report = OrderStatusReport::new(
            account,
            mapping.instrument,
            Some(client),
            order.venue_order_id,
            Some(execution.side),
            order.order_type,
            tif,
            status,
            quantity,
            filled_qty,
            order.placed_at,
            observed_at,
            observed_at,
            None,
        );

        report.price = limit;
        Ok(OpeningOrderEvidence::Complete(Box::new(report)))
    }
}

pub(crate) enum OpeningOrderEvidence {
    Complete(Box<OrderStatusReport>),
    Incomplete {
        missing_time_in_force: bool,
        missing_limit_price: bool,
    },
}

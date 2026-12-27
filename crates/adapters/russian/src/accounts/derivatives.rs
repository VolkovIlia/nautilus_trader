//! Discovery and broker-backed custody reports for RUB accounts with derivatives.

use std::{collections::BTreeMap, time::Duration};

use nautilus_core::{Params, UUID4};
use nautilus_model::{
    enums::AccountType, events::AccountState, financial::TermsBook, reports::OrderStatusReport,
};

use super::*;

pub(super) fn inventory_selection(
    account: &str,
    portfolio: &Portfolio,
    requested: &[(InstrumentFamily, InstrumentId)],
) -> anyhow::Result<Vec<(InstrumentFamily, InstrumentId)>> {
    anyhow::ensure!(
        portfolio.account_id == account && portfolio.virtual_positions.is_empty(),
        "invalid account portfolio"
    );
    let mut selected = requested.to_vec();
    let mut held = BTreeMap::new();

    for row in &portfolio.positions {
        if row.instrument_type == "currency" && row.ticker == "RUB000UTSTOM" {
            continue;
        }
        let family = super::discovery::account_family(&row.instrument_type)?;
        segment(&row.ticker)?;
        segment(&row.class_code)?;
        let id = format!("{}-{}.MOEX", row.ticker, row.class_code).parse::<InstrumentId>()?;
        anyhow::ensure!(
            held.insert(id, family).is_none(),
            "duplicate portfolio listing"
        );
    }

    for (family, id) in requested {
        if let Some(actual) = held.remove(id) {
            anyhow::ensure!(
                *family == actual,
                "requested family conflicts with portfolio"
            );
        }
    }
    selected.extend(held.into_iter().map(|(id, family)| (family, id)));
    anyhow::ensure!(
        !selected.is_empty(),
        "no account instruments or requested listings"
    );
    Ok(selected)
}

// Compare the entire operation set, including fee and margin posting IDs.
// Cursor values describe pagination and can change between requests.
pub(crate) fn contract_operations(
    rows: impl IntoIterator<Item = Value>,
) -> anyhow::Result<BTreeMap<String, Value>> {
    let mut result = BTreeMap::new();

    for mut row in rows {
        row.as_object_mut()
            .context("invalid derivative operation")?
            .remove("cursor");
        let id = row["id"]
            .as_str()
            .context("missing derivative operation ID")?
            .to_owned();
        anyhow::ensure!(
            !id.is_empty() && result.insert(id, row).is_none(),
            "invalid or duplicate derivative operation"
        );
    }
    Ok(result)
}

// Delisted contracts can lose their ticker and board. Never infer identity
// from a reused symbol or treat a custody transfer as an executed order.
fn contract_executions(
    item: &VerifiedInstrument,
    rows: BTreeMap<String, Value>,
) -> anyhow::Result<BTreeMap<String, Value>> {
    let manifest = &item.manifest;
    let mut selected = BTreeMap::new();
    let mut fees = Vec::new();

    for (id, row) in rows {
        let kind = row["type"]
            .as_str()
            .context("missing contract operation type")?;
        let same_uid = row["instrumentUid"] == manifest.mapping.uid;
        let same_position = row["positionUid"] == manifest.position_uid;

        match kind {
            "OPERATION_TYPE_BUY" | "OPERATION_TYPE_SELL" => {
                anyhow::ensure!(
                    row["instrumentUid"].as_str().is_some_and(|s| !s.is_empty())
                        && same_uid == same_position,
                    "ambiguous contract execution identity"
                );

                if same_uid {
                    anyhow::ensure!(
                        row["instrumentType"] == family_name(manifest.family)
                            && row.get("ticker").is_none_or(
                                |ticker| ticker == "" || ticker == manifest.ticker.as_str()
                            )
                            && row.get("classCode").is_none_or(
                                |board| board == "" || board == manifest.class_code.as_str()
                            ),
                        "conflicting contract identity"
                    );
                    selected.insert(id, row);
                }
            }
            "OPERATION_TYPE_BROKER_FEE" => fees.push((id, row)),
            "OPERATION_TYPE_INPUT_SECURITIES"
            | "OPERATION_TYPE_OUTPUT_SECURITIES"
            | "OPERATION_TYPE_ACCRUING_VARMARGIN"
            | "OPERATION_TYPE_WRITING_OFF_VARMARGIN"
            | "OPERATION_TYPE_OPTION_EXPIRATION" => {}
            _ if same_uid || same_position => {
                anyhow::bail!("unsupported contract operation")
            }
            _ => {}
        }
    }

    for (id, fee) in fees {
        let parent = fee["parentOperationId"]
            .as_str()
            .context("missing contract fee parent")?;

        if selected.contains_key(parent) {
            selected.insert(id, fee);
        } else {
            anyhow::ensure!(
                fee["instrumentUid"] != manifest.mapping.uid
                    && fee["positionUid"] != manifest.position_uid,
                "unmatched contract fee"
            );
        }
    }
    Ok(selected)
}

impl TBankClient {
    /// Discover MOEX holdings and verify them against a second account observation.
    ///
    /// Requested listings come first, followed by remaining holdings in instrument ID order.
    /// The provider contains current definitions only. It grants no trading permissions.
    ///
    /// # Errors
    /// Returns an error if identities, quantities, terms or account observations conflict.
    pub async fn moex_account_instruments(
        &self,
        account: &str,
        requested: &[(InstrumentFamily, InstrumentId)],
        max_age_ns: u64,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        self.discover_account(account, requested, max_age_ns, None, None)
            .await
    }

    /// Return the verified RUB wallet and signed positions of a quiet derivative account.
    /// Shares, funds and bonds may share the account. Reported averages never imply fills.
    ///
    /// # Errors
    /// Returns an error if the inventory is incomplete, orders are active, collateral
    /// cannot be attributed or account observations disagree.
    pub async fn derivative_snapshot(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountBalance, Vec<PositionStatusReport>)> {
        let (state, reports) = self
            .derivative_account_state(account, universe, max_age_ns)
            .await?;
        let [balance] = state.balances.as_slice() else {
            anyhow::bail!("expected a single derivative balance");
        };
        Ok((*balance, reports))
    }

    /// Return a reported RUB account state and signed positions from the same broker reads.
    /// Variation margin is retained as observed metadata and never added to cash.
    ///
    /// # Errors
    /// Returns an error if the account, instruments, cash or collateral cannot be reconciled.
    pub async fn derivative_account_state(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountState, Vec<PositionStatusReport>)> {
        let id = self.scoped_account(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid derivative observation budget"
        );
        universe.check_position_scope()?;
        universe.check_derivative_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let verified = universe.verify_all(self).await?;
            let (before, after, balance, at) = self
                .derivative_observations(account, &verified, decode, max_age_ns, None)
                .await?;
            universe.check_inventory_terms(&verified, at)?;
            let mut reports = after.security_position_reports(id, &verified, None)?;
            after.attach_reported_averages(&before, &mut reports);
            Ok((after.derivative_state(id, &verified, balance, at)?, reports))
        })
        .await
        .context("derivative account observation timed out")?
    }

    /// Read executed trades for one contract after its final trading session.
    /// Supply the original trusted instrument object and matching publication.
    /// This query verifies orders and fees only. It makes no claim about current
    /// holdings, variation margin, settlement or expiration.
    ///
    /// # Errors
    /// Returns an error if the reference, trading window, order evidence or fees conflict.
    pub async fn archived_derivative_fill_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        instrument_bytes: &[u8],
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let id = self.derivative_history_account(account, max_age_ns, max_pages)?;
        let (item, book) = universe.archived_contract(instrument_bytes)?;
        let last = crate::lifecycle::timestamp(&item.source["instrument"]["lastTradeDate"])?;
        anyhow::ensure!(last < now(), "contract trading window is still open");
        tokio::time::timeout(
            Duration::from_nanos(max_age_ns),
            self.contract_fills(id, &item, &book, max_age_ns, max_pages),
        )
        .await
        .context("archived derivative fill history timed out")?
    }

    /// Verify trades and fees for one broker-listed future or option on a mixed account.
    /// The original terms must cover every trade. This query does not reconcile custody.
    ///
    /// # Errors
    /// Returns an error if the listing, trade identities, amounts or broker evidence conflict.
    pub async fn contract_fill_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        instrument_id: InstrumentId,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let id = self.derivative_history_account(account, max_age_ns, max_pages)?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let item = universe.verify_contract(self, instrument_id).await?;
            let terms = universe.execution_terms(std::slice::from_ref(&item), now())?;
            let book = TermsBook::new(terms)?;
            self.contract_fills(id, &item, &book, max_age_ns, max_pages)
                .await
        })
        .await
        .context("contract fill history timed out")?
    }

    async fn contract_fills(
        &self,
        id: AccountId,
        item: &VerifiedInstrument,
        book: &TermsBook,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let account = id.get_issuers_id();
        let access = self.account_access(account).await?;
        let opened = access
            .opened_at
            .context("missing derivative account opening time")?;
        let scope = history_recovery::ContractHistory {
            environment: self.environment(),
            account: id,
            opened,
            instruments: std::slice::from_ref(item),
            book,
        };
        let (mut history, _) = self
            .read_contract_history(&scope, max_pages, Some(item))
            .await?;
        let after = self.account_access(account).await?;
        let at = now();
        access.window.validate(at, max_age_ns, max_age_ns)?;
        after.window.validate(at, max_age_ns, max_age_ns)?;
        anyhow::ensure!(
            access.opened_at == after.opened_at && access.full_access == after.full_access,
            "derivative account access changed"
        );
        history.as_of = at;
        scope.reports(&history)
    }

    fn derivative_history_account(
        &self,
        account: &str,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<AccountId> {
        let id = self.scoped_account(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns) && (1..=100).contains(&max_pages),
            "invalid derivative history budget"
        );
        Ok(id)
    }

    async fn read_contract_history(
        &self,
        scope: &history_recovery::ContractHistory<'_>,
        max_pages: usize,
        selected: Option<&VerifiedInstrument>,
    ) -> anyhow::Result<(history_recovery::ReconciledSpotHistory, UnixNanos)> {
        let (history, end, _) = self
            .read_contract_orders(scope, max_pages, selected, None)
            .await?;
        Ok((history, end))
    }

    pub(crate) async fn read_contract_orders(
        &self,
        scope: &history_recovery::ContractHistory<'_>,
        max_pages: usize,
        selected: Option<&VerifiedInstrument>,
        report_ids: Option<&HashSet<&str>>,
    ) -> anyhow::Result<(
        history_recovery::ReconciledSpotHistory,
        UnixNanos,
        Vec<OrderStatusReport>,
    )> {
        self.contract_orders(scope, max_pages, selected, report_ids, None)
            .await
    }

    pub(crate) async fn read_partial_contract(
        &self,
        scope: &history_recovery::ContractHistory<'_>,
        max_pages: usize,
        order: &crate::orders::PreparedOrder,
        venue: &str,
    ) -> anyhow::Result<history_recovery::ReconciledSpotHistory> {
        let (history, _, _) = self
            .contract_orders(
                scope,
                max_pages,
                None,
                Some(&HashSet::new()),
                Some((order, venue)),
            )
            .await?;
        anyhow::ensure!(
            history.orders.contains_key(venue),
            "missing active contract operation"
        );
        Ok(history)
    }

    async fn contract_orders(
        &self,
        scope: &history_recovery::ContractHistory<'_>,
        max_pages: usize,
        selected: Option<&VerifiedInstrument>,
        report_ids: Option<&HashSet<&str>>,
        partial: Option<(&crate::orders::PreparedOrder, &str)>,
    ) -> anyhow::Result<(
        history_recovery::ReconciledSpotHistory,
        UnixNanos,
        Vec<OrderStatusReport>,
    )> {
        let account = scope.account.get_issuers_id();
        let read = |through| async move {
            let rows =
                reconciliation::account_operations(self, account, scope.opened, through, max_pages)
                    .await?;
            let operations = contract_operations(rows)?;
            match selected {
                Some(item) => contract_executions(item, operations),
                None => Ok(operations),
            }
        };
        let at = now();
        let operations = read(at).await?;
        let mut history = if selected.is_none() && report_ids.is_none() {
            scope.replay_fill_history(at, &operations)?
        } else {
            scope.replay(at, operations.values().cloned().collect())?
        };

        let requested = report_ids.map_or(0, HashSet::len);
        let mut reports = Vec::with_capacity(requested);

        for execution in &mut history.executions {
            let query = execution.order_query(account, self.environment())?;
            let raw = self.order_state(query).await?;
            let row = operations
                .get(&execution.operation_id)
                .context("missing derivative operation")?;

            if let Some((local, venue)) = partial
                && venue == execution.operation_id
            {
                let order = scope.verify_partial(execution, row, &raw, local)?;
                history.orders.insert(execution.operation_id.clone(), order);
                continue;
            }
            let order = scope.verify(execution, row, raw.clone())?;
            // Standalone fill reads can verify executions even when an archived
            // order lacks a native point limit. Journal owners retain terms
            // for every order, including those outside the requested subset.
            if let Some(ids) = report_ids {
                execution.confirm_opening(&order, scope.listing(execution)?, &raw)?;
                if ids.contains(execution.operation_id.as_str()) {
                    reports.push(scope.order_report(execution, &order, row, &raw, now())?);
                }
            }
            history.orders.insert(execution.operation_id.clone(), order);
        }
        let end = now();
        anyhow::ensure!(
            at <= end && operations == read(end).await?,
            "derivative operations changed during recovery"
        );
        anyhow::ensure!(
            reports.len() == requested,
            "missing selected historical order"
        );
        Ok((history, end, reports))
    }

    /// Recover futures and option fills from account opening without a local journal.
    /// Requires a quiet derivatives-only account and original listings covering all trades.
    /// Cash option expirations reconcile holdings and payouts without creating trades.
    ///
    /// # Errors
    /// Returns an error if history is incomplete, holdings change or order evidence conflicts.
    pub async fn derivative_fill_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<Vec<FillReport>> {
        let id = self.derivative_history_account(account, max_age_ns, max_pages)?;
        universe.check_position_scope()?;
        universe.check_derivative_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let access = self.account_access(account).await?;
            let opened = access
                .opened_at
                .context("missing derivative account opening time")?;
            let verified = universe.verify_all(self).await?;
            let book = TermsBook::new(universe.execution_terms(&verified, now())?)?;
            let scope = history_recovery::ContractHistory {
                environment: self.environment(),
                account: id,
                opened,
                instruments: &verified,
                book: &book,
            };
            self.require_quiet_derivative_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            let (mut history, end) = self.read_contract_history(&scope, max_pages, None).await?;
            let after = self.account_observation(account, &verified).await?;
            let right = self.account_withdrawal(account).await?;
            self.require_quiet_derivative_account(account).await?;
            let last = self.account_access(account).await?;
            let as_of = now();
            access.window.validate(as_of, max_age_ns, max_age_ns)?;
            last.window.validate(as_of, max_age_ns, max_age_ns)?;
            anyhow::ensure!(
                access.opened_at == last.opened_at
                    && access.full_access == last.full_access
                    && left.window.received_at <= history.as_of
                    && end <= after.positions_window.started_at,
                "derivative access or chronology changed"
            );
            before.verify_convergence(&after, as_of, max_age_ns, max_age_ns)?;
            let balance = before.derivative_balance(&verified, &left, as_of, max_age_ns)?;
            anyhow::ensure!(
                balance == after.derivative_balance(&verified, &right, as_of, max_age_ns)?
                    && balance.total.as_decimal()
                        == Decimal::try_from_i128_with_scale(history.cash_nanos, 9)?,
                "derivative cash history or collateral mismatch"
            );
            after.verify_positions(&history.positions)?;
            history.as_of = as_of;
            scope.reports(&history)
        })
        .await
        .context("derivative fill history timed out")?
    }

    pub(crate) async fn derivative_observations(
        &self,
        account: &str,
        verified: &[VerifiedInstrument],
        decode_inventory: impl Fn(
            &str,
            Value,
            Value,
            &[VerifiedInstrument],
            (ObservationWindow, ObservationWindow),
        ) -> anyhow::Result<AccountObservation>,
        max_age_ns: u64,
        working: Option<(&HashSet<String>, i128)>,
    ) -> anyhow::Result<(
        AccountObservation,
        AccountObservation,
        AccountBalance,
        UnixNanos,
    )> {
        let check_orders = async || {
            if let Some((requests, priced)) = working {
                self.account_no_stops(account).await?;
                anyhow::ensure!(
                    !requests.is_empty()
                        && priced > 0
                        && reconciliation::active_requests(self, account).await? == *requests,
                    "working purchases changed during wallet observation"
                );
                Ok(())
            } else {
                self.require_quiet_derivative_account(account).await
            }
        };
        let read = async || {
            let raw = self.read_inventory(account).await?;
            decode_inventory(account, raw.positions, raw.portfolio, verified, raw.windows)
        };
        check_orders().await?;
        let before = read().await?;
        let left = self.account_withdrawal(account).await?;
        before.wait_for_average_refresh(max_age_ns).await;
        let after = read().await?;
        let right = self.account_withdrawal(account).await?;
        check_orders().await?;
        let at = now();
        before.verify_convergence(&after, at, max_age_ns, max_age_ns)?;
        anyhow::ensure!(
            left.window.received_at <= after.positions_window.started_at,
            "derivative wallet observations out of order"
        );
        let reconcile = |inventory: &AccountObservation, withdrawal: &WithdrawalObservation| {
            if let Some((_, priced)) = working {
                inventory.priced_derivative_balance(verified, withdrawal, priced, at, max_age_ns)
            } else {
                inventory.derivative_balance(verified, withdrawal, at, max_age_ns)
            }
        };
        let prior = reconcile(&before, &left)?;
        let balance = reconcile(&after, &right)?;
        anyhow::ensure!(prior == balance, "derivative collateral changed");
        Ok((before, after, balance, at))
    }

    pub(crate) async fn require_quiet_derivative_account(
        &self,
        account: &str,
    ) -> anyhow::Result<()> {
        self.account_no_stops(account).await?;
        anyhow::ensure!(
            reconciliation::active_requests(self, account)
                .await?
                .is_empty(),
            "active derivative account orders"
        );
        Ok(())
    }
}

impl AccountObservation {
    fn derivative_state(
        &self,
        account: AccountId,
        verified: &[VerifiedInstrument],
        balance: AccountBalance,
        at: UnixNanos,
    ) -> anyhow::Result<AccountState> {
        let margin = self
            .futures_margin
            .as_ref()
            .context("missing derivative margin observation")?;
        let kind = if verified
            .iter()
            .any(|item| item.manifest.family == InstrumentFamily::Future)
        {
            AccountType::Margin
        } else {
            AccountType::Cash
        };
        Ok(AccountState::new(
            account,
            kind,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            self.portfolio_window.received_at,
            at,
            Some(Currency::RUB()),
        )
        .with_info(Some(Params::new(
            [margin.account_info()].into_iter().collect(),
        ))))
    }

    // Positions.money includes the guarantee on held futures, but excludes
    // working purchases. The portfolio reports the full settlement wallet.
    pub(crate) fn derivative_order_block(&self) -> anyhow::Result<i128> {
        let ([wallet], [block], [row]) = (
            self.money.as_slice(),
            self.blocked_money.as_slice(),
            self.currency_rows.as_slice(),
        ) else {
            anyhow::bail!("missing derivative order wallet or block");
        };
        let total = row.quantity;
        let orders = total
            .mantissa()
            .checked_sub(wallet.amount_nanos)
            .context("derivative order wallet overflow")?;
        anyhow::ensure!(
            total.scale() == 9
                && wallet.currency == Currency::RUB()
                && block.currency == Currency::RUB()
                && wallet.amount_nanos >= 0
                && orders >= 0
                && orders <= block.amount_nanos
                && self
                    .portfolio_rub
                    .as_ref()
                    .is_some_and(|(uid, amount)| *uid == row.uid && *amount == block.amount_nanos),
            "unverified derivative order wallet"
        );
        Ok(orders)
    }

    pub(crate) fn priced_derivative_balance(
        &self,
        verified: &[VerifiedInstrument],
        withdrawal: &WithdrawalObservation,
        priced: i128,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<AccountBalance> {
        anyhow::ensure!(
            self.derivative_order_block()? == priced,
            "broker order block differs from priced DAY purchases"
        );
        self.reconcile_order_balance(verified, withdrawal, priced, at, max_age_ns, None)
    }

    pub(crate) fn derivative_order_balance(
        &self,
        verified: &[VerifiedInstrument],
        purchases: &HashSet<InstrumentId>,
        withdrawal: &WithdrawalObservation,
        minimum_nanos: i128,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<AccountBalance> {
        anyhow::ensure!(
            !purchases.is_empty(),
            "missing working derivative purchases"
        );

        for id in purchases {
            anyhow::ensure!(
                verified.iter().any(|item| {
                    item.manifest.mapping.instrument == *id
                        && matches!(
                            item.manifest.family,
                            InstrumentFamily::Future | InstrumentFamily::Option
                        )
                }),
                "unverified working derivative purchase for {id}"
            );
        }
        self.reconcile_order_balance(
            verified,
            withdrawal,
            minimum_nanos,
            at,
            max_age_ns,
            Some(purchases),
        )
    }

    fn reconcile_order_balance(
        &self,
        verified: &[VerifiedInstrument],
        withdrawal: &WithdrawalObservation,
        minimum_nanos: i128,
        at: UnixNanos,
        max_age_ns: u64,
        sandbox_purchases: Option<&HashSet<InstrumentId>>,
    ) -> anyhow::Result<AccountBalance> {
        let orders = self.derivative_order_block()?;
        withdrawal.window.validate(at, max_age_ns, max_age_ns)?;
        let locked = self.blocked_money[0].amount_nanos;
        let total = self.currency_rows[0].quantity.mantissa();
        let guarantee = locked - orders;
        let mut held_futures = false;

        for holding in &self.holdings {
            let item = verified
                .iter()
                .find(|item| item.manifest.mapping.instrument == holding.instrument)
                .context("unmapped derivative position")?;
            // Covering an existing short requires its own reservation and order intent.
            let independent_short = item.manifest.family == InstrumentFamily::Future
                && sandbox_purchases.is_some_and(|ids| !ids.contains(&holding.instrument))
                && holding
                    .quantity
                    .checked_rem(i64::from(item.manifest.mapping.lot_size))
                    == Some(0);
            anyhow::ensure!(
                holding.blocked == 0
                    && (holding.quantity >= 0 || independent_short)
                    && (matches!(
                        item.manifest.family,
                        InstrumentFamily::Future | InstrumentFamily::Option
                    ) || sandbox_purchases.is_none()
                        && matches!(
                            item.manifest.family,
                            InstrumentFamily::Share
                                | InstrumentFamily::Fund
                                | InstrumentFamily::Bond
                        )),
                "unsupported derivative position with active purchases"
            );
            held_futures |=
                holding.quantity != 0 && item.manifest.family == InstrumentFamily::Future;
        }
        anyhow::ensure!(
            self.portfolio_window.received_at <= withdrawal.window.started_at
                && minimum_nanos > 0
                && orders >= minimum_nanos
                && total >= locked
                && held_futures == (guarantee > 0)
                && withdrawal.blocked == self.blocked_money
                && matches!(withdrawal.money.as_slice(), [value] if value.currency == Currency::RUB() && value.amount_nanos == total)
                && match withdrawal.guarantee.as_slice() {
                    [] => guarantee == 0,
                    [value] => value.currency == Currency::RUB() && value.amount_nanos == guarantee,
                    _ => false,
                },
            "unverified derivative order collateral"
        );
        let money = |nanos| -> anyhow::Result<Money> {
            Ok(Money::from_decimal_exact(
                Decimal::try_from_i128_with_scale(nanos, 9)?,
                Currency::RUB(),
            )?)
        };
        Ok(AccountBalance::new_checked(
            money(total)?,
            money(locked)?,
            money(total - locked)?,
        )?)
    }

    pub(crate) fn derivative_balance(
        &self,
        verified: &[VerifiedInstrument],
        withdrawal: &WithdrawalObservation,
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<AccountBalance> {
        let guarantee = withdrawal.verify_futures_guarantee(self, at, max_age_ns)?;
        let [wallet] = self.money.as_slice() else {
            anyhow::bail!("one explicit RUB derivative wallet required");
        };
        let [row] = self.currency_rows.as_slice() else {
            anyhow::bail!("one RUB portfolio row required");
        };
        let held = self.holdings.iter().any(|h| {
            h.quantity != 0
                && verified.iter().any(|item| {
                    item.manifest.family == InstrumentFamily::Future
                        && item.manifest.mapping.instrument == h.instrument
                })
        });
        let total = Decimal::try_from_i128_with_scale(wallet.amount_nanos, 9)?;
        anyhow::ensure!(
            wallet.currency == Currency::RUB()
                && wallet.amount_nanos >= guarantee
                && held == (guarantee > 0)
                && self.holdings.iter().all(|h| h.blocked == 0)
                && self.blocked_money.first().map_or(0, |m| m.amount_nanos) == guarantee
                && row.quantity == total
                && self
                    .portfolio_rub
                    .as_ref()
                    .is_some_and(|(uid, locked)| *uid == row.uid && *locked == guarantee),
            "unverified RUB derivative collateral"
        );
        let locked = Decimal::try_from_i128_with_scale(guarantee, 9)?;
        let money = |v| Money::from_decimal_exact(v, Currency::RUB());
        Ok(AccountBalance::new_checked(
            money(total)?,
            money(locked)?,
            money(total - locked)?,
        )?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::accounts::tests::window;

    #[rstest::rstest]
    fn flat_contract_order_block_requires_matching_wallets_and_no_position_guarantee() {
        let (mut future, _) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let mut option = future.clone();
        option.manifest.family = InstrumentFamily::Option;
        option.manifest.mapping.instrument = "OPT.MOEX".parse().unwrap();
        option.manifest.mapping.uid = "opt".into();
        option.manifest.position_uid = "opt-pos".into();
        let items = [future, option];
        let positions = json!({"accountId":"a","money":[{"currency":"rub","units":"749","nano":900_000_000}],
            "blocked":[{"currency":"rub","units":"250","nano":100_000_000}]});
        let portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency","ticker":"RUB000UTSTOM",
             "quantity":{"units":"1000"},"blockedLots":{"units":"250","nano":100_000_000}}
        ]});
        let inventory = decode(
            "a",
            positions.clone(),
            portfolio,
            &items,
            (window(1, 2), window(2, 3)),
        )
        .unwrap();
        let raw =
            json!({"money":[{"currency":"rub","units":"1000"}],"blocked":positions["blocked"]});
        let withdrawal = WithdrawalObservation::decode(raw.clone(), window(3, 4)).unwrap();
        let purchases = HashSet::from([items[0].manifest.mapping.instrument]);
        let minimum = 250_100_000_000;
        let balance = inventory
            .derivative_order_balance(&items, &purchases, &withdrawal, minimum, 5.into(), 10)
            .unwrap();
        assert_eq!(balance.total.as_decimal(), Decimal::from(1000));
        assert_eq!(balance.locked.as_decimal(), Decimal::new(2501, 1));
        assert_eq!(balance.free.as_decimal(), Decimal::new(7499, 1));
        assert!(
            inventory
                .derivative_balance(&items, &withdrawal, 5.into(), 10)
                .is_err()
        );

        for invalid in [0, minimum + 1] {
            assert!(
                inventory
                    .derivative_order_balance(
                        &items,
                        &purchases,
                        &withdrawal,
                        invalid,
                        5.into(),
                        10
                    )
                    .is_err()
            );
        }
        assert!(
            inventory
                .derivative_order_balance(&items, &purchases, &withdrawal, minimum, 15.into(), 10)
                .is_err()
        );

        for field in ["blocked", "money", "blockedGuarantee"] {
            let mut changed = raw.clone();
            changed[field] = json!([{"currency":"rub","units":"250","nano":100_000_001}]);
            let wrong = WithdrawalObservation::decode(changed, window(3, 4)).unwrap();
            assert!(
                inventory
                    .derivative_order_balance(&items, &purchases, &wrong, minimum, 5.into(), 10)
                    .is_err()
            );
        }
    }

    #[rstest::rstest]
    #[case(false)]
    #[case(true)]
    fn working_purchase_cannot_spend_held_futures_guarantee(#[case] mixed: bool) {
        let (mut future, _) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let mut items = vec![future.clone()];
        if mixed {
            let mut option = future;
            option.manifest.family = InstrumentFamily::Option;
            option.manifest.mapping.instrument = "OPT.MOEX".parse().unwrap();
            option.manifest.mapping.uid = "opt".into();
            option.manifest.position_uid = "opt-pos".into();
            items.insert(0, option);
        }
        let positions = json!({"accountId":"a","money":[{"currency":"rub","units":"900"}],
            "blocked":[{"currency":"rub","units":"350","nano":100_000_000}],
            "futures":[{"instrumentUid":"uid","positionUid":"pos","balance":"1"}]});
        let portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency","ticker":"RUB000UTSTOM",
             "quantity":{"units":"1000"},"blockedLots":{"units":"350","nano":100_000_000}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"futures","quantity":{"units":"1"}}
        ]});
        let windows = (window(1, 2), window(2, 3));
        assert!(decode("a", positions.clone(), portfolio.clone(), &items, windows).is_err());
        let purchases = HashSet::from([items[0].manifest.mapping.instrument]);
        let minimum_nanos = 100_000_000_000;
        let reservation = ClassReservation::Buy { minimum_nanos };

        if mixed {
            let mut conflict = portfolio.clone();
            conflict["positions"][0]["instrumentUid"] = json!("opt");
            assert!(
                decode_scoped(
                    "a",
                    positions.clone(),
                    conflict,
                    &items,
                    windows,
                    Some(&reservation.into())
                )
                .is_err()
            );
        }
        let inventory = decode_scoped(
            "a",
            positions,
            portfolio,
            &items,
            windows,
            Some(&reservation.into()),
        )
        .unwrap();
        assert_eq!(inventory.derivative_order_block().unwrap(), minimum_nanos);
        let raw = json!({"money":[{"currency":"rub","units":"1000"}],
            "blocked":[{"currency":"rub","units":"350","nano":100_000_000}],
            "blockedGuarantee":[{"currency":"rub","units":"250","nano":100_000_000}]});
        let verify = |value, minimum| {
            let withdrawal = WithdrawalObservation::decode(value, window(3, 4)).unwrap();
            inventory.derivative_order_balance(
                &items,
                &purchases,
                &withdrawal,
                minimum,
                5.into(),
                10,
            )
        };
        let balance = verify(raw.clone(), minimum_nanos).unwrap();
        assert_eq!(balance.total.as_decimal(), Decimal::from(1000));
        assert_eq!(balance.free.as_decimal(), Decimal::new(6499, 1));
        assert_eq!(balance.locked.as_decimal(), Decimal::new(3501, 1));
        assert!(verify(raw.clone(), minimum_nanos + 1).is_err());
        for key in ["money", "blocked", "blockedGuarantee"] {
            let mut changed = raw.clone();
            changed[key][0]["nano"] = json!(100_000_001);
            assert!(verify(changed, minimum_nanos).is_err());
        }
        let mut missing = raw;
        missing["blockedGuarantee"] = json!([]);
        assert!(verify(missing, minimum_nanos).is_err());
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future)]
    #[case(InstrumentFamily::Option)]
    fn working_purchase_preserves_independent_short_guarantee(#[case] family: InstrumentFamily) {
        let (mut future, _) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let mut peer = future.clone();
        peer.manifest.family = family;
        peer.manifest.mapping.instrument = InstrumentId::from("PEER.MOEX");
        peer.manifest.mapping.uid = "peer".into();
        peer.manifest.position_uid = "peer-pos".into();
        let short = future.manifest.mapping.instrument;
        let target = peer.manifest.mapping.instrument;
        let items = [peer, future];
        let positions = json!({"accountId":"a","money":[{"currency":"rub","units":"900"}],
            "blocked":[{"currency":"rub","units":"350"}],
            "futures":[{"instrumentUid":"uid","positionUid":"pos","balance":"-20"}]});
        let portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency","ticker":"RUB000UTSTOM",
             "quantity":{"units":"1000"},"blockedLots":{"units":"350"}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"futures","quantity":{"units":"-20"}}
        ]});
        let minimum_nanos = 100_000_000_000;
        let reservation = ClassReservation::Buy { minimum_nanos };
        let inventory = decode_scoped(
            "a",
            positions,
            portfolio,
            &items,
            (window(1, 2), window(2, 3)),
            Some(&reservation.into()),
        )
        .unwrap();
        let raw = json!({"money":[{"currency":"rub","units":"1000"}],
            "blocked":[{"currency":"rub","units":"350"}],
            "blockedGuarantee":[{"currency":"rub","units":"250"}]});
        let withdrawal = WithdrawalObservation::decode(raw, window(3, 4)).unwrap();
        let verify = |inventory: &AccountObservation, purchases: &[InstrumentId]| {
            inventory.derivative_order_balance(
                &items,
                &purchases.iter().copied().collect(),
                &withdrawal,
                minimum_nanos,
                5.into(),
                10,
            )
        };
        let balance = verify(&inventory, &[target]).unwrap();
        assert_eq!(balance.free.as_decimal(), Decimal::from(650));
        assert_eq!(balance.locked.as_decimal(), Decimal::from(350));
        assert!(verify(&inventory, &[]).is_err());
        assert!(verify(&inventory, &[short, target]).is_err());
        assert!(verify(&inventory, &[InstrumentId::from("UNKNOWN.MOEX")]).is_err());
        assert!(
            inventory
                .priced_derivative_balance(&items, &withdrawal, minimum_nanos, 5.into(), 10)
                .is_err()
        );
        let mut invalid = inventory;
        invalid.holdings[0].quantity = -19;
        invalid.holdings[0].unblocked = -19;
        assert!(verify(&invalid, &[target]).is_err());
    }

    #[rstest::rstest]
    fn production_day_block_requires_exact_split_and_withdrawal(
        #[values(false, true)] securities: bool,
    ) {
        let (mut future, _) = crate::orders::tests::fixture();
        future.manifest.family = InstrumentFamily::Future;
        let mut items = vec![future.clone()];
        let rub = |units: i64| json!({"currency":"rub","units":units.to_string()});
        let mut positions = json!({"accountId":"a","money":[rub(900)],"blocked":[rub(350)],
            "futures":[{"instrumentUid":"uid","positionUid":"pos","balance":"1"}]});
        let mut portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency","ticker":"RUB000UTSTOM",
             "currentPrice":rub(1),"quantity":{"units":"1000"},"blockedLots":{"units":"350"}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"futures","quantity":{"units":"1"}}
        ]});

        if securities {
            let mut share = future;
            share.manifest.family = InstrumentFamily::Share;
            share.manifest.mapping.instrument = "SBER.MOEX".parse().unwrap();
            share.manifest.mapping.uid = "share".into();
            share.manifest.position_uid = "share-pos".into();
            items.push(share);
            positions["securities"] =
                json!([{"instrumentUid":"share","positionUid":"share-pos","balance":"10"}]);
            portfolio["positions"].as_array_mut().unwrap().push(json!({"instrumentUid":"share","positionUid":"share-pos","instrumentType":"share","quantity":{"units":"10"}}));
        }
        let read = |priced| {
            crate::production_cash::decode_derivative_inventory(
                "a",
                positions.clone(),
                portfolio.clone(),
                &items,
                (window(1, 2), window(2, 3)),
                priced,
            )
        };
        let price = 100_000_000_000;
        assert!(read(None).is_err());
        assert!(read(Some(price - 1)).is_err());
        assert!(read(Some(price + 1)).is_err());
        let inventory = read(Some(price)).unwrap();
        let verify = |guarantee, priced| {
            let raw = json!({"money":[rub(1000)],"blocked":[rub(350)],"blockedGuarantee":[rub(guarantee)]});
            let withdrawal = WithdrawalObservation::decode(raw, window(3, 4)).unwrap();
            inventory.priced_derivative_balance(&items, &withdrawal, priced, 5.into(), 10)
        };
        let balance = verify(250, price).unwrap();
        assert_eq!(balance.free.as_decimal(), Decimal::from(650));
        assert_eq!(balance.locked.as_decimal(), Decimal::from(350));
        assert!(verify(249, price).is_err());
        assert!(verify(250, price - 1).is_err());
        assert!(verify(350, price).is_err());
    }

    #[rstest::rstest]
    fn archived_derivative_fills_require_both_ids_and_preserve_related_debits() {
        let (mut item, _) = crate::orders::tests::bond_fixture();
        item.manifest.family = InstrumentFamily::Option;
        let trade = json!({
            "id": "order", "instrumentUid": "uid", "positionUid": "pos",
            "instrumentType": "option", "ticker": "", "classCode": "",
            "type": "OPERATION_TYPE_BUY"
        });
        let fee = json!({
            "id": "debit", "parentOperationId": "order", "type": "OPERATION_TYPE_BROKER_FEE"
        });
        let transfer = json!({
            "id": "transfer", "instrumentUid": "uid", "positionUid": "pos",
            "type": "OPERATION_TYPE_INPUT_SECURITIES"
        });
        let other = json!({
            "id": "other", "instrumentUid": "other-uid", "positionUid": "other-position",
            "type": "OPERATION_TYPE_SELL", "ticker": "TEST", "classCode": "TQBR"
        });
        let select = |rows| contract_executions(&item, contract_operations(rows).unwrap());
        let selected = select(vec![fee.clone(), transfer, other, trade.clone()]).unwrap();
        assert_eq!(
            selected,
            contract_operations(vec![trade.clone(), fee.clone()]).unwrap()
        );

        for (field, wrong) in [
            ("instrumentUid", "other"),
            ("positionUid", "other"),
            ("ticker", "OTHER"),
            ("classCode", "OTHER"),
            ("instrumentType", "futures"),
        ] {
            let mut changed = trade.clone();
            changed[field] = json!(wrong);
            assert!(select(vec![changed]).is_err());
        }
        let mut orphan = fee;
        orphan["instrumentUid"] = json!("uid");
        assert!(select(vec![orphan]).is_err());
        let mut unknown = trade;
        unknown["type"] = json!("OPERATION_TYPE_UNKNOWN");
        assert!(select(vec![unknown]).is_err());
    }

    #[rstest::rstest]
    fn contract_operations_preserve_fee_identity_across_pages() {
        let fee = json!({"id":"fee","parentOperationId":"buy","cursor":"first"});
        let buy = json!({"id":"buy"});
        let original = contract_operations(vec![fee.clone(), buy.clone()]).unwrap();
        let mut next = fee.clone();
        next["cursor"] = json!("next");
        assert_eq!(
            original,
            contract_operations(vec![buy.clone(), next.clone()]).unwrap()
        );
        next["id"] = json!("changed");
        assert_ne!(original, contract_operations(vec![buy, next]).unwrap());
        assert!(contract_operations(vec![fee.clone(), fee]).is_err());
    }

    #[rstest::rstest]
    fn account_discovery_preserves_request_order_and_rejects_conflicting_listings() {
        let row = |ticker: &str, kind: &str| {
            json!({"instrumentType":kind,"ticker":ticker,
            "classCode":"TQBR","instrumentUid":ticker,"positionUid":format!("pos-{ticker}"),
            "quantity":{"units":"1"}})
        };
        let portfolio = |rows: Vec<Value>| {
            serde_json::from_value::<Portfolio>(json!({"accountId":"a","positions":rows})).unwrap()
        };
        let held = portfolio(vec![
            row("VTBR", "share"),
            row("SBER", "share"),
            row("RUB000UTSTOM", "currency"),
        ]);
        let future = (
            InstrumentFamily::Future,
            InstrumentId::from("SRH7-SPBFUT.MOEX"),
        );
        let vtbr = (
            InstrumentFamily::Share,
            InstrumentId::from("VTBR-TQBR.MOEX"),
        );
        let sber = (
            InstrumentFamily::Share,
            InstrumentId::from("SBER-TQBR.MOEX"),
        );
        assert_eq!(
            inventory_selection("a", &held, &[future, vtbr]).unwrap(),
            vec![future, vtbr, sber]
        );
        assert_eq!(
            inventory_selection("a", &held, &[]).unwrap(),
            vec![sber, vtbr]
        );
        assert!(inventory_selection("b", &held, &[]).is_err());
        assert!(inventory_selection("a", &held, &[(InstrumentFamily::Fund, sber.1)]).is_err());

        for rows in [
            vec![row("TEST", "unknown")],
            vec![row("SBER", "share"), row("SBER", "share")],
            vec![],
        ] {
            assert!(inventory_selection("a", &portfolio(rows), &[]).is_err());
        }
    }

    #[rstest::rstest]
    #[case(-2)]
    #[case(3)]
    fn derivative_snapshot_reconciles_signed_mixed_inventory_and_exact_collateral(
        #[case] lots: i64,
    ) {
        let (stock, _) = crate::orders::tests::fixture();
        let listing = |family, name: &str| {
            let mut item = stock.clone();
            item.manifest.family = family;
            item.manifest.mapping.instrument = format!("{name}.MOEX").parse().unwrap();
            item.manifest.mapping.uid = name.to_string();
            item.manifest.mapping.lot_size = 1;
            item.manifest.position_uid = format!("pos-{name}");
            item
        };
        let items = [
            listing(InstrumentFamily::Future, "FUT"),
            listing(InstrumentFamily::Option, "OPT"),
            listing(InstrumentFamily::Future, "PEER"),
            stock,
        ];
        let positions = json!({"accountId":"a","money":[{"currency":"rub","units":"1000"}],
            "blocked":[{"currency":"rub","units":"250","nano":100_000_000}],
            "securities":[{"instrumentUid":"uid","positionUid":"pos","balance":"10"}],
            "futures":[{"instrumentUid":"FUT","positionUid":"pos-FUT","balance":lots.to_string()}],
            "options":[{"instrumentUid":"OPT","positionUid":"pos-OPT","balance":"1"}]});
        let portfolio = json!({"accountId":"a","positions":[
            {"instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency","ticker":"RUB000UTSTOM",
             "quantity":{"units":"1000"},"blockedLots":{"units":"250","nano":100_000_000}},
            {"instrumentUid":"uid","positionUid":"pos","instrumentType":"share","quantity":{"units":"10"}},
            {"instrumentUid":"FUT","positionUid":"pos-FUT","instrumentType":"futures","quantity":{"units":lots.to_string()}},
            {"instrumentUid":"OPT","positionUid":"pos-OPT","instrumentType":"option","quantity":{"units":"1"}}
        ]});
        let read = |rows| {
            decode(
                "a",
                positions.clone(),
                rows,
                &items,
                (window(1, 2), window(2, 3)),
            )
        };
        let inventory = read(portfolio.clone()).unwrap();
        let withdrawal = json!({"money":positions["money"],"blocked":positions["blocked"],"blockedGuarantee":positions["blocked"]});
        let balance = |raw| {
            inventory.derivative_balance(
                &items,
                &WithdrawalObservation::decode(raw, window(3, 4)).unwrap(),
                5.into(),
                10,
            )
        };
        let wallet = balance(withdrawal.clone()).unwrap();
        assert_eq!(wallet.total.as_decimal(), Decimal::from(1000));
        assert_eq!(wallet.locked.as_decimal(), Decimal::new(2501, 1));
        assert_eq!(wallet.free.as_decimal(), Decimal::new(7499, 1));
        let reports = inventory
            .security_position_reports(AccountId::from("TBANK_PRODUCTION-a"), &items, None)
            .unwrap();
        assert_eq!(
            reports
                .iter()
                .map(|r| r.signed_decimal_qty)
                .collect::<Vec<_>>(),
            vec![
                Decimal::from(lots),
                Decimal::ONE,
                Decimal::ZERO,
                Decimal::TEN
            ]
        );

        let mut marked = portfolio.clone();
        let amount = |nano| json!({"currency":"rub","nano":nano});
        marked["totalVarMargin"] = amount(-1);
        marked["totalVarMarginSettled"] = amount(0);
        marked["positions"][2]["varMargin"] = amount(-11);
        marked["positions"][2]["varMarginSettled"] = amount(0);
        marked["positions"][3]["varMargin"] = amount(10);
        let state = |rows| {
            read(rows)
                .unwrap()
                .derivative_state(
                    AccountId::from("TBANK_PRODUCTION-a"),
                    &items,
                    wallet,
                    5.into(),
                )
                .unwrap()
        };
        let observed = state(marked.clone());
        assert_eq!(observed.balances, vec![wallet]);
        assert!(observed.margins.is_empty() && observed.is_reported);
        assert_eq!(observed.account_type, AccountType::Margin);
        assert_eq!(observed.ts_event, UnixNanos::from(3));
        assert_eq!(observed.ts_init, UnixNanos::from(5));
        let info = observed
            .info
            .as_ref()
            .unwrap()
            .get("tbank.futures_margin.v1")
            .unwrap();
        assert_eq!(info["account_indicative_nanos"], "-1");
        assert_eq!(info["account_scheduled_nanos"], "0");
        assert!(info["position_indicative_nanos"].is_null());
        assert!(info["position_scheduled_nanos"].is_null());
        assert_eq!(
            info["positions"],
            json!({
                "FUT.MOEX": {"indicative_nanos":"-11", "scheduled_nanos":"0"},
                "OPT.MOEX": {"indicative_nanos":"10", "scheduled_nanos":null}
            })
        );
        marked["positions"].as_array_mut().unwrap().reverse();
        assert_eq!(state(marked.clone()).info, observed.info);
        // The live poll compares info to suppress duplicate account events.
        let later = decode(
            "a",
            positions.clone(),
            marked.clone(),
            &items,
            (window(6, 7), window(7, 8)),
        )
        .unwrap()
        .derivative_state(observed.account_id, &items, wallet, 10.into())
        .unwrap();
        assert_ne!(observed.ts_event, later.ts_event);
        assert_eq!(observed.info, later.info);
        marked["positions"][0]["varMargin"]["currency"] = json!("usd");
        assert!(read(marked).is_err());

        for field in ["blocked", "blockedGuarantee", "money"] {
            let mut changed = withdrawal.clone();
            changed[field][0]["nano"] = json!(1);
            assert!(balance(changed).is_err());
        }
        let mut wrong_total = portfolio.clone();
        wrong_total["positions"][0]["quantity"]["units"] = json!("1250");
        assert!(read(wrong_total).is_err());
        let mut reversed = portfolio;
        reversed["positions"][2]["quantity"]["units"] = json!((-lots).to_string());
        assert!(read(reversed).is_err());
    }
}

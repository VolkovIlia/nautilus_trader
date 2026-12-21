//! Discovery and broker-backed custody reports for RUB accounts with derivatives.

use std::{collections::BTreeMap, time::Duration};

use nautilus_core::{Params, UUID4};
use nautilus_model::{enums::AccountType, events::AccountState, financial::TermsBook};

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
fn contract_operations(rows: Vec<Value>) -> anyhow::Result<BTreeMap<String, Value>> {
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
        self.discover_account(account, requested, max_age_ns, None)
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
                .derivative_observations(account, &verified, max_age_ns)
                .await?;
            let mut reports = after.security_position_reports(id, &verified, None)?;
            after.attach_reported_averages(&before, &mut reports);
            Ok((after.derivative_state(id, &verified, balance, at)?, reports))
        })
        .await
        .context("derivative account observation timed out")?
    }

    /// Recover sandbox futures and option fills from account opening without a local journal.
    /// Requires a quiet derivatives-only account and original listings covering all trades.
    /// Futures principal never enters the wallet. Expirations and transfers are unsupported.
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
        let id = self.scoped_account(account)?;
        anyhow::ensure!(
            self.environment() == Environment::Sandbox,
            "derivative fill history requires sandbox"
        );
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns) && (1..=100).contains(&max_pages),
            "invalid derivative history budget"
        );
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
                account: id,
                opened,
                instruments: &verified,
                book: &book,
            };
            self.require_quiet_derivative_account(account).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            let at = now();
            let rows =
                reconciliation::account_operations(self, account, opened, at, max_pages).await?;
            let operations = contract_operations(rows)?;
            let mut history = scope.replay(at, operations.values().cloned().collect())?;

            for execution in &history.executions {
                let query = execution.order_query(account, self.environment())?;
                let raw = self.order_state(query).await?;
                let row = operations
                    .get(&execution.operation_id)
                    .context("missing derivative operation")?;
                let order = scope.verify(execution, row, raw)?;
                history.orders.insert(execution.operation_id.clone(), order);
            }
            let end = now();
            let rows =
                reconciliation::account_operations(self, account, opened, end, max_pages).await?;
            anyhow::ensure!(
                operations == contract_operations(rows)?,
                "derivative operations changed during recovery"
            );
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
                    && left.window.received_at <= at
                    && at <= end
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
        max_age_ns: u64,
    ) -> anyhow::Result<(
        AccountObservation,
        AccountObservation,
        AccountBalance,
        UnixNanos,
    )> {
        self.require_quiet_derivative_account(account).await?;
        let before = self.account_observation(account, verified).await?;
        let left = self.account_withdrawal(account).await?;
        before.wait_for_average_refresh(max_age_ns).await;
        let after = self.account_observation(account, verified).await?;
        let right = self.account_withdrawal(account).await?;
        self.require_quiet_derivative_account(account).await?;
        let at = now();
        before.verify_convergence(&after, at, max_age_ns, max_age_ns)?;
        anyhow::ensure!(
            left.window.received_at <= after.positions_window.started_at,
            "derivative wallet observations out of order"
        );
        let prior = before.derivative_balance(verified, &left, at, max_age_ns)?;
        let balance = after.derivative_balance(verified, &right, at, max_age_ns)?;
        anyhow::ensure!(prior == balance, "derivative collateral changed");
        Ok((before, after, balance, at))
    }

    async fn require_quiet_derivative_account(&self, account: &str) -> anyhow::Result<()> {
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

    fn derivative_balance(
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

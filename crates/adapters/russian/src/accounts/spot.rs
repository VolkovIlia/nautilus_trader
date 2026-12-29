//! Converged custody and RUB wallet observations for shares, funds and bonds.

use std::time::Duration;

use nautilus_core::{Params, UUID4};
use nautilus_model::{enums::AccountType, events::AccountState};

use super::*;

impl TBankClient {
    /// Reconstruct native fills and external netting cycles for RUB shares, funds and bonds.
    ///
    /// Include every traded listing, even for closed positions. This reads a quiet
    /// account twice and confirms the orders between the two operations reads.
    /// No execution journal or trading permission is required.
    ///
    /// # Errors
    ///
    /// Returns an error if the account has orders or stops, the history cannot
    /// be reconciled, a native conversion fails or the observation budget expires.
    pub async fn spot_execution_snapshot(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<(Vec<FillReport>, Vec<Position>)> {
        self.spot_executions(account, universe, trader_id, max_age_ns, max_pages, None)
            .await
    }

    /// Reconstruct production fills and position cycles with exact per-trade
    /// commissions and historical indexed bond quotes from broker reports.
    ///
    /// # Errors
    /// Returns an error if reports, order stages, operations or custody disagree,
    /// report coverage is incomplete or the observation budget expires.
    pub async fn spot_execution_snapshot_with_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(Vec<FillReport>, Vec<Position>)> {
        self.spot_executions(
            account,
            universe,
            trader_id,
            max_age_ns,
            max_pages,
            Some(tasks),
        )
        .await
    }

    async fn spot_executions(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        trader_id: TraderId,
        max_age_ns: u64,
        max_pages: usize,
        tasks: Option<&[BrokerReportTask]>,
    ) -> anyhow::Result<(Vec<FillReport>, Vec<Position>)> {
        let cut = self
            .quiet_history(
                account,
                universe,
                max_age_ns,
                max_pages,
                HistoryScope::Spot(tasks),
            )
            .await?;
        let definitions = universe.delivery_instruments(&cut.instruments)?;
        cut.history.spot_execution_snapshot(
            cut.account,
            trader_id,
            &definitions,
            cut.coverage.as_ref(),
        )
    }

    /// Returns reported RUB balances and net security positions from one observation window.
    /// Two independent withdrawal reads must confirm both free and locked money.
    /// This does not attribute blocks to orders or grant trading permission.
    ///
    /// # Errors
    ///
    /// Returns an error if scope, settlement terms, inventory, wallet or freshness checks fail.
    pub async fn spot_account_state(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountState, Vec<PositionStatusReport>)> {
        let id = self.scoped_account(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid spot observation budget"
        );
        universe.check_position_scope()?;
        universe.check_spot_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let verified = universe.verify_all(self).await?;
            let before = self.account_observation(account, &verified).await?;
            let left = self.account_withdrawal(account).await?;
            before.wait_for_average_refresh(max_age_ns).await;
            let after = self.account_observation(account, &verified).await?;
            let right = self.account_withdrawal(account).await?;
            let at = now();
            universe.check_inventory_terms(&verified, at)?;
            after.spot_reports(id, &verified, &before, (&left, &right), at, max_age_ns)
        })
        .await
        .context("spot account observation timed out")?
    }

    /// Return a quiet production account with cash postings and exact bond cost basis.
    /// Include every traded security and report task needed to cover the full history.
    ///
    /// # Errors
    /// Returns an error if report coverage is incomplete, settlement or custody
    /// disagrees with operations, or the observation budget expires.
    pub async fn spot_account_state_with_reports(
        &self,
        account: &str,
        universe: &TBankInstrumentUniverse,
        max_age_ns: u64,
        max_pages: usize,
        tasks: &[BrokerReportTask],
    ) -> anyhow::Result<(AccountState, Vec<PositionStatusReport>)> {
        let id = self.scoped_account(account)?;
        crate::broker_report::validate_tasks(self.environment(), account, tasks)?;
        universe.check_spot_inventory()?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let cut = universe
                .checked_cash_history(self, account, max_age_ns, max_pages)
                .await?;
            let (audit, history, verified, settlements) =
                self.reconcile_reported_spot(tasks, cut).await?;
            let at = now();
            audit.window.validate(at, max_age_ns, max_age_ns)?;
            universe.check_inventory_terms(&verified, at)?;
            let inventory = &audit.account.inventory;
            let reports = inventory.security_position_reports(id, &verified, None)?;
            let mut state = inventory.spot_state(id, audit.account.balance, audit.window, at)?;
            history.attach_cash_postings(&mut state)?;
            history.attach_reported_bond_values(
                &mut state,
                &verified,
                inventory,
                max_age_ns,
                settlements,
            )?;
            Ok((state, reports))
        })
        .await
        .context("reported spot account observation timed out")?
    }
}

impl AccountObservation {
    fn spot_reports(
        &self,
        account: AccountId,
        instruments: &[VerifiedInstrument],
        before: &Self,
        withdrawals: (&WithdrawalObservation, &WithdrawalObservation),
        at: UnixNanos,
        max_age_ns: u64,
    ) -> anyhow::Result<(AccountState, Vec<PositionStatusReport>)> {
        let (left, right) = withdrawals;
        verify_recovery_wallet_components(before, left, self, right, at, max_age_ns)?;
        let [total] = right.money.as_slice() else {
            anyhow::bail!("expected one RUB withdrawal wallet");
        };
        let balance = self.recovery_cash_balance(total.amount_nanos)?;
        let mut reports = self.security_position_reports(account, instruments, None)?;
        self.attach_reported_averages(before, &mut reports);
        let window = ObservationWindow {
            started_at: before.positions_window.started_at,
            received_at: right.window.received_at,
        };
        Ok((self.spot_state(account, balance, window, at)?, reports))
    }

    pub(crate) fn spot_state(
        &self,
        account: AccountId,
        balance: AccountBalance,
        window: ObservationWindow,
        at: UnixNanos,
    ) -> anyhow::Result<AccountState> {
        let mut positions = BTreeMap::new();

        for holding in &self.holdings {
            anyhow::ensure!(
                holding.unblocked >= 0 && holding.quantity >= 0,
                "short spot holding in recovery inventory"
            );
            let mark = self.bond_marks.get(&holding.instrument);
            positions.insert(
                holding.instrument.to_string(),
                json!({
                    "free_units": holding.unblocked,
                    "blocked_units": holding.blocked,
                    "dirty_rub_nanos": mark.map(|m| m.dirty.to_string()),
                    "accrued_rub_nanos": mark.map(|m| m.accrued.to_string()),
                }),
            );
        }
        let info = json!({
            "positions": positions,
            "started_at_ns": window.started_at.as_u64(),
            "confirmed_at_ns": window.received_at.as_u64(),
        });
        let state = AccountState::new(
            account,
            AccountType::Cash,
            vec![balance],
            vec![],
            true,
            UUID4::new(),
            self.portfolio_window.received_at,
            at,
            Some(Currency::RUB()),
        )
        .with_info(Some(Params::new(
            [("tbank.spot.v1".to_owned(), info)].into_iter().collect(),
        )));
        Ok(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    #[case("TBANK_SANDBOX-a")]
    #[case("TBANK_PRODUCTION-a")]
    fn mixed_spot_account_state_keeps_title_blocks_and_accrual_out_of_cash(#[case] id: &str) {
        let account = AccountId::from(id);
        let mut items = Vec::new();
        let mut positions = json!({"accountId":"a","money":[{"currency":"rub","units":"100"}],
            "blocked":[{"currency":"rub","units":"25"}],"securities":[]});
        let mut portfolio = json!({"accountId":"a","positions":[{
            "instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
            "ticker":"RUB000UTSTOM","quantity":{"units":"125"},"blockedLots":{"units":"25"}
        }],
            "totalAmountPortfolio":{"currency":"rub","units":"185"},
            "totalAmountCurrencies":{"currency":"rub","units":"125"},
            "totalAmountShares":{"currency":"rub","units":"10"},
            "totalAmountBonds":{"currency":"rub","units":"20"},
            "totalAmountEtf":{"currency":"rub","units":"30"}
        });

        for (family, free, locked) in [
            (InstrumentFamily::Share, 20, 10),
            (InstrumentFamily::Fund, 40, 0),
            (InstrumentFamily::Bond, 1, 1),
        ] {
            let (mut item, _) = crate::orders::tests::fixture();
            let name = family_name(family);
            item.manifest.family = family;
            item.manifest.mapping.uid = name.into();
            item.manifest.position_uid = format!("pos-{name}");
            item.manifest.mapping.instrument = format!("{name}.MOEX").parse().unwrap();
            positions["securities"].as_array_mut().unwrap().push(json!({
                "instrumentUid":name,"positionUid":format!("pos-{name}"),
                "balance":free,"blocked":locked
            }));
            portfolio["positions"].as_array_mut().unwrap().push(json!({
                "instrumentUid":name,"positionUid":format!("pos-{name}"),"instrumentType":name,
                "quantity":{"units":free+locked},"blockedLots":{"units":locked},
                "currentPrice":{"currency":"rub","units":"10"},
                "currentNkd":{"currency":"rub","units":"1","nano":1}
            }));
            items.push(item);
        }
        let window = |at: u64| ObservationWindow {
            started_at: at.into(),
            received_at: (at + 1).into(),
        };
        let read = |at| {
            decode(
                "a",
                positions.clone(),
                portfolio.clone(),
                &items,
                (window(at), window(at + 1)),
            )
            .unwrap()
        };
        let before = read(1);
        let after = read(4);
        let withdrawal = |at| {
            WithdrawalObservation::decode(
                json!({
                    "money":[{"currency":"rub","units":"125"}],
                    "blocked":[{"currency":"rub","units":"25"}]
                }),
                window(at),
            )
            .unwrap()
        };
        let left = withdrawal(3);
        let right = withdrawal(6);
        let observe = |inventory: &AccountObservation, last: &WithdrawalObservation| {
            inventory.spot_reports(account, &items, &before, (&left, last), 7.into(), 6)
        };
        let (state, reports) = observe(&after, &right).unwrap();
        assert_eq!(state.account_id, account);
        assert!(state.is_reported);
        assert_eq!(state.ts_event, after.portfolio_window.received_at);
        assert_eq!(state.ts_init, right.window.received_at);
        assert_eq!(state.balances[0].total.as_decimal(), Decimal::from(125));
        assert_eq!(state.balances[0].free.as_decimal(), Decimal::from(100));
        assert_eq!(state.balances[0].locked.as_decimal(), Decimal::from(25));
        assert_eq!(reports.len(), 3);
        for (report, units) in reports.iter().zip([30, 40, 2]) {
            assert_eq!(report.signed_decimal_qty, Decimal::from(units));
            assert_eq!(report.ts_last, state.ts_event);
            assert!(report.avg_px_open.is_none());
        }
        let meta = state.info.as_ref().unwrap().get("tbank.spot.v1").unwrap();
        let rows = &meta["positions"];
        assert_eq!(rows["share.MOEX"]["blocked_units"], 10);
        assert_eq!(rows["etf.MOEX"]["free_units"], 40);
        assert_eq!(rows["bond.MOEX"]["blocked_units"], 1);
        assert_eq!(rows["bond.MOEX"]["dirty_rub_nanos"], "22000000002");
        assert_eq!(rows["bond.MOEX"]["accrued_rub_nanos"], "2000000002");

        let mut changed = after.clone();
        changed.holdings[0].blocked += 1;
        changed.holdings[0].unblocked -= 1;
        assert!(observe(&changed, &right).is_err());
        let mut wrong = withdrawal(6);
        wrong.blocked[0].amount_nanos += 1;
        assert!(observe(&after, &wrong).is_err());
        assert!(observe(&after, &left).is_err());
        assert!(
            after
                .spot_reports(account, &items, &before, (&left, &right), 8.into(), 6)
                .is_err()
        );
    }
}

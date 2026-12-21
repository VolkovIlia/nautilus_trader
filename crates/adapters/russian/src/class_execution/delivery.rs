//! Sandbox delivery recovery using the same account and execution reports as `LiveNode`.

use super::*;

impl TBankSandboxExecutionConfig {
    fn delivery_context(&self) -> anyhow::Result<(ClassScope, SandboxOrderClient)> {
        let config = &self.reconciliation;
        let scope = ClassScope::configured(config, &self.terms, self.max_age_ns)?;
        anyhow::ensure!(
            scope.verified.manifest.family == InstrumentFamily::Currency,
            "expected verified sandbox delivery instruments"
        );

        for item in scope.instruments() {
            crate::accounts::delivery_asset(item)?;
        }
        let owner = SandboxOrderClient::reopen_class(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
            Arc::clone(&scope.book),
        )?;
        scope.check_delivery_journal(owner.journal())?;
        Ok((scope, owner))
    }

    /// Reconcile executed opening orders before any local submission. Use a
    /// separate account scope for delivery instruments and for shares or funds.
    /// Requires an unlocked journal. Persists the verified opening history.
    ///
    /// # Errors
    /// Returns an error if orders are active, scope is invalid or evidence is incomplete.
    pub async fn reconcile_opening_fills(&self) -> anyhow::Result<Vec<FillReport>> {
        if !self
            .reconciliation
            .instruments
            .iter()
            .any(|item| item.manifest.family == InstrumentFamily::Currency)
        {
            return self
                .reconciliation
                .reconcile_opening_fills(self.max_age_ns)
                .await;
        }
        let (scope, mut owner) = self.delivery_context()?;
        owner.journal().verify_private_recovery_inventory()?;
        anyhow::ensure!(
            owner.journal().requests().is_empty(),
            "opening reconciliation requires a journal without local orders"
        );
        let (cut, _) = owner
            .reconcile_delivery(
                scope.instruments(),
                Arc::clone(&scope.book),
                scope.max_age_ns,
                scope.max_pages,
            )
            .await?;
        cut.history
            .delivery_fill_reports(cut.account, &cut.instruments)
    }

    /// Refresh an established sandbox currency or metal journal without a running node.
    /// Returns the account, native mass status and pre-journal execution facts, in that
    /// order. Working orders must belong to this journal. Recovery can append broker
    /// observations and settlements but never sends a trading command.
    ///
    /// # Errors
    /// Returns an error if the journal is locked, opening history is missing,
    /// broker evidence conflicts or the configured observation budget expires.
    pub async fn refresh_delivery_state(
        &self,
        client_id: ClientId,
    ) -> anyhow::Result<(AccountState, ExecutionMassStatus, Vec<ExecutionFillFact>)> {
        let (mut scope, mut owner) = self.delivery_context()?;
        let account = owner.account_id()?;
        let journal = owner.journal();
        journal.require_consistent_executions()?;
        let opened_at = journal
            .rest_spot_baseline()
            .context("missing sandbox delivery opening history")?
            .opened_at;
        let config = &self.reconciliation;
        let client = TBankClient::new(
            Environment::Sandbox,
            config.token.clone(),
            config.timeout_secs,
        )?;
        tokio::time::timeout(
            Duration::from_nanos(scope.max_age_ns),
            Box::pin(async {
                let access = owner.account_access().await?;
                anyhow::ensure!(
                    access.full_access && access.opened_at == Some(opened_at),
                    "sandbox delivery account changed or inaccessible"
                );
                scope.refresh_listings(&client).await?;
                scope
                    .verify_opening_orders(&client, owner.journal())
                    .await?;
                let cut = scope
                    .reconcile(&client, &mut owner, account, ClassRefresh::Full)
                    .await?;
                cut.require_fresh(clock(), scope.max_age_ns)?;
                let state = cut.account_state(account, &scope);
                let (status, opening) = scope.mass_status(client_id, account, cut)?;
                Ok((state, status, opening))
            }),
        )
        .await
        .context("sandbox delivery reconciliation timed out")?
    }
}

impl ClassScope {
    // Recovery can append observations while reading working and terminal
    // orders. Reject an incomplete configuration before the first refresh.
    pub(super) fn check_delivery_journal(
        &self,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<()> {
        if let Some(baseline) = journal.rest_spot_baseline() {
            for execution in &baseline.executions {
                self.listing(execution.instrument_id)?;
            }
        }

        for request in journal.requests() {
            let order = journal.order(request).context("missing delivery order")?;
            let listing = self.listing(order.instrument())?;
            let mapping = &listing.manifest.mapping;
            let terms =
                self.book
                    .resolve(order.instrument(), order.prepared_at(), order.prepared_at())?;
            anyhow::ensure!(
                mapping.uid == order.uid()
                    && order.native_units(1)? == i64::from(mapping.lot_size)
                    && mapping.price_precision == order.price_precision()
                    && mapping.size_precision == order.size_precision()
                    && terms.id == order.terms_id(),
                "delivery journal outside configured instrument scope"
            );
        }
        Ok(())
    }

    pub(super) async fn verify_opening_orders(
        &self,
        client: &TBankClient,
        journal: &crate::order_journal::OrderJournal,
    ) -> anyhow::Result<()> {
        let history = journal
            .rest_spot_baseline()
            .context("missing sandbox delivery opening history")?;

        for execution in &history.executions {
            let query = execution.order_query(journal.account(), Environment::Sandbox)?;
            let raw = client.order_state(query).await?;
            let order = crate::history_recovery::verify_order(
                execution,
                self.listing(execution.instrument_id)?,
                raw,
                false,
                false,
            )?;
            anyhow::ensure!(
                history.orders.get(&execution.operation_id) == Some(&order),
                "delivery opening order changed"
            );
        }
        Ok(())
    }
}

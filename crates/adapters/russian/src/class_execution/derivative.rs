//! Production derivative observation uses the same broker cut as the live client.

use super::*;
use crate::execution_client::TBankProductionExecutionConfig;

impl ClassExecutionClient {
    pub(super) fn observes_production_derivative(&self) -> bool {
        self.client.environment() == Environment::Production && self.scope.is_derivative()
    }
}

impl TBankProductionExecutionConfig {
    pub(super) fn derivative_observer(&self) -> anyhow::Result<SandboxOrderClient> {
        let config = &self.reconciliation;
        anyhow::ensure!(
            self.additional_instruments.is_empty()
                && matches!(config.instruments.as_slice(), [item]
                    if item.manifest.mapping.instrument == self.instrument
                        && matches!(item.manifest.family, InstrumentFamily::Future | InstrumentFamily::Option)),
            "expected one production derivative"
        );
        let owner = SandboxOrderClient::reopen_production(
            &config.journal_path,
            &config.broker_account,
            config.token.clone(),
            config.timeout_secs,
            self.instrument,
            None,
        )?;
        ClassScope::check_observer_journal(owner.journal(), self.instrument)?;
        Ok(owner)
    }

    /// Verify a flat production derivative account without starting a node.
    ///
    /// The unlocked journal must belong to this contract and contain no local orders.
    /// The returned mass status covers the observation time only.
    ///
    /// # Errors
    /// Returns an error if the contract, cash, margin or order inventory cannot be verified.
    pub async fn refresh_derivative_state(
        &self,
        client_id: ClientId,
    ) -> anyhow::Result<(AccountState, ExecutionMassStatus)> {
        let config = &self.reconciliation;
        let mut scope = ClassScope::configured(config, &self.terms, self.max_age_ns)?;
        let mut owner = self.derivative_observer()?;
        let account = owner.account_id()?;
        let client = TBankClient::new(
            Environment::Production,
            config.token.clone(),
            config.timeout_secs,
        )?;
        tokio::time::timeout(
            Duration::from_nanos(self.max_age_ns),
            Box::pin(async {
                scope.refresh_listings(&client).await?;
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
        let (profile, _, _) = crate::production_risk::tests::setup();
        assert!(create(config.clone().with_risk(profile).as_ref()).is_err());
        config.reconciliation.broker_account = "other".into();
        assert!(create(&config).is_err());
        config.reconciliation.broker_account = "account".into();
        config.additional_instruments.push(instrument);
        assert!(create(&config).is_err());
    }
}

//! A flat production account can be observed without inventing historical derivative fills.

use super::*;
use crate::{
    production_cash::{ProductionCashAudit, ProductionMarginAudit},
    tbank::Environment,
};

impl ClassScope {
    pub(crate) fn is_derivative(&self) -> bool {
        matches!(
            self.verified.manifest.family,
            InstrumentFamily::Future | InstrumentFamily::Option
        )
    }

    pub(crate) fn check_observer_journal(
        journal: &OrderJournal,
        instrument: InstrumentId,
    ) -> anyhow::Result<()> {
        journal.require_consistent_executions()?;
        journal.verify_private_recovery_inventory()?;
        anyhow::ensure!(
            journal.production_scope().len() == 1
                && journal.production_scope().contains(&instrument)
                && journal.requests().is_empty()
                && journal.rest_spot_baseline().is_none(),
            "derivative observation requires an empty single-contract production journal"
        );
        Ok(())
    }

    pub(crate) fn check_derivative_journal(&self, journal: &OrderJournal) -> anyhow::Result<()> {
        Self::check_observer_journal(journal, self.instrument())
    }

    pub(super) async fn production_derivative_cut(
        &self,
        client: &TBankClient,
        account: &str,
    ) -> anyhow::Result<ClassCut> {
        anyhow::ensure!(
            client.environment() == Environment::Production
                && self.is_derivative()
                && self.instruments().len() == 1,
            "expected one production derivative"
        );
        let started_at = clock();
        let before = client.audit_production_margin(account).await?;
        let audit = client
            .production_cash_cut(account, self.instruments(), self.max_age_ns)
            .await?;
        let after = client.audit_production_margin(account).await?;
        verify_flat_margin(audit.balance.total, before.as_ref(), after.as_ref())?;
        self.flat_derivative_cut(audit, started_at, clock())
    }

    fn flat_derivative_cut(
        &self,
        audit: ProductionCashAudit,
        started_at: UnixNanos,
        at: UnixNanos,
    ) -> anyhow::Result<ClassCut> {
        anyhow::ensure!(
            audit.access.account == audit.inventory.account
                && started_at <= audit.access.window.started_at
                && audit.inventory.portfolio_window.received_at <= at
                && audit.inventory.holdings.is_empty()
                && audit.inventory.reported_cash_exposure_rub_nanos == Some(0)
                && audit.balance.total.as_decimal() >= Decimal::ZERO
                && audit.balance.locked.as_decimal().is_zero(),
            "invalid flat production account observation"
        );
        let listing = &self.verified;
        anyhow::ensure!(
            listing.observed_at <= started_at
                && listing
                    .manifest
                    .expected_activation
                    .is_some_and(|start| start <= started_at)
                && listing
                    .manifest
                    .expected_expiry
                    .is_some_and(|expiry| at < expiry)
                && self.book.resolve(self.instrument(), at, at)?.id == listing.terms_id,
            "production derivative outside verified contract lifetime"
        );
        let cut = ClassCut {
            futures_margin: audit.inventory.futures_margin.clone(),
            production_inventory: Some(Box::new(audit.inventory)),
            opening: Vec::new(),
            opening_at: at,
            local_units: Decimal::ZERO,
            orders: Vec::new(),
            facts: Vec::new(),
            units: Decimal::ZERO,
            balances: vec![audit.balance],
            started_at,
            at,
            delivery: None,
            evidence: BTreeMap::new(),
            bond: None,
        };
        cut.require_fresh(at, self.max_age_ns)?;
        Ok(cut)
    }
}

fn verify_flat_margin(
    balance: Money,
    before: Option<&ProductionMarginAudit>,
    after: Option<&ProductionMarginAudit>,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        before.is_some() == after.is_some(),
        "margin access changed during observation"
    );
    let zero = Money::zero(Currency::RUB());

    for margin in [before, after].into_iter().flatten() {
        anyhow::ensure!(
            margin.liquid_portfolio == balance
                && margin.margin.initial == zero
                && margin.margin.maintenance == zero
                && margin.margin_with_orders == zero
                && margin.funds_shortfall == zero,
            "production derivative account has unexplained collateral or debt"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use nautilus_model::types::MarginBalance;

    use super::*;
    use crate::accounts::{AccountAccess, ObservationWindow, decode};

    #[rstest::rstest]
    fn production_derivative_rejects_margin_changes_and_any_residual_reserve() {
        let cash = Money::from_decimal_exact(Decimal::from(100), Currency::RUB()).unwrap();
        let zero = Money::zero(Currency::RUB());
        let mut margin = ProductionMarginAudit {
            liquid_portfolio: cash,
            margin: MarginBalance::new_checked(zero, zero, None).unwrap(),
            margin_with_orders: zero,
            funds_shortfall: zero,
        };
        verify_flat_margin(cash, None, None).unwrap();
        verify_flat_margin(cash, Some(&margin), Some(&margin)).unwrap();
        assert!(verify_flat_margin(cash, Some(&margin), None).is_err());
        assert!(verify_flat_margin(cash, None, Some(&margin)).is_err());

        for field in 0..5 {
            margin.liquid_portfolio = if field == 0 { zero } else { cash };
            margin.margin.initial = if field == 1 { cash } else { zero };
            margin.margin.maintenance = if field == 2 { cash } else { zero };
            margin.margin_with_orders = if field == 3 { cash } else { zero };
            margin.funds_shortfall = if field == 4 { cash } else { zero };
            assert!(verify_flat_margin(cash, Some(&margin), Some(&margin)).is_err());
        }
    }

    #[rstest::rstest]
    #[case(InstrumentFamily::Future, AccountType::Margin)]
    #[case(InstrumentFamily::Option, AccountType::Cash)]
    fn production_derivative_flat_cut_is_bounded_and_reports_no_synthetic_fills(
        #[case] family: InstrumentFamily,
        #[case] expected: AccountType,
    ) {
        let (mut verified, terms) = crate::orders::tests::fixture();
        verified.manifest.family = family;
        verified.manifest.expected_activation = Some(5.into());
        verified.manifest.expected_expiry = Some(30.into());
        let scope = ClassScope {
            verified,
            book: Arc::new(TermsBook::new(vec![terms]).unwrap()),
            delivery_scope: Arc::default(),
            max_short_lots: None,
            asset_wallet: None,
            max_age_ns: 10,
            max_pages: 1,
        };
        let window = |n: u64| ObservationWindow {
            started_at: n.into(),
            received_at: (n + 1).into(),
        };
        let cash = Money::from_decimal_exact(Decimal::from(100), Currency::RUB()).unwrap();
        let audit = || {
            let zero = json!({"currency":"rub","units":"0"});
            let wallet = json!({"currency":"rub","units":"100"});
            let inventory = decode(
                "account",
                json!({"accountId":"account","money":[wallet]}),
                json!({"accountId":"account","positions":[{
                    "instrumentUid":"rub","positionUid":"rub-pos","instrumentType":"currency",
                    "ticker":"RUB000UTSTOM","quantity":{"units":"100"},"blockedLots":{"units":"0"},
                    "currentPrice":{"currency":"rub","units":"1"}
                }],"totalAmountShares":zero,"totalAmountBonds":zero,"totalAmountEtf":zero,
                "totalAmountCurrencies":wallet,"totalAmountPortfolio":wallet}),
                scope.instruments(),
                (window(14), window(16)),
            )
            .unwrap();
            ProductionCashAudit {
                access: AccountAccess {
                    account: "account".into(),
                    full_access: false,
                    opened_at: Some(1.into()),
                    window: window(12),
                },
                balance: AccountBalance::new_checked(cash, Money::zero(Currency::RUB()), cash)
                    .unwrap(),
                inventory,
            }
        };
        let cut = scope
            .flat_derivative_cut(audit(), 11.into(), 19.into())
            .unwrap();
        let state = cut.account_state(
            Environment::Production.account_id("account").unwrap(),
            &scope,
        );
        assert!(state.is_reported);
        assert_eq!(state.account_type, expected);
        assert_eq!(state.balances[0].total, cash);
        assert!(cut.facts.is_empty() && cut.orders.is_empty() && cut.opening.is_empty());
        assert!(cut.units.is_zero());
        let mut changed = audit();
        changed.inventory.reported_cash_exposure_rub_nanos = Some(1);
        assert!(
            scope
                .flat_derivative_cut(changed, 11.into(), 19.into())
                .is_err()
        );
        assert!(
            scope
                .flat_derivative_cut(audit(), 11.into(), 22.into())
                .is_err()
        );
        assert!(
            scope
                .flat_derivative_cut(audit(), 11.into(), 16.into())
                .is_err()
        );
        assert!(
            scope
                .flat_derivative_cut(audit(), 11.into(), 30.into())
                .is_err()
        );
    }
}

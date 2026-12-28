//! Production execution keeps the complete provider inventory independent of order permissions.

use std::{borrow::Borrow, collections::HashSet, path::PathBuf};

use anyhow::Context;
use nautilus_core::{UnixNanos, string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::{
    financial::{DatedTerms, QuoteConvention},
    identifiers::InstrumentId,
    types::Currency,
};

use super::{InstrumentFamily, TBankInstrumentUniverse, VerifiedInstrument};
use crate::{
    class_recovery::ClassScope,
    execution_client::{
        TBankProductionExecutionConfig, TBankReconciliationConfig, validate_production_scope,
    },
    tbank::{Environment, TBankClient},
};

impl TBankProductionExecutionConfig {
    /// Reverify the entire provider against production and retain the explicit order scope.
    ///
    /// The first scope ID anchors the journal. This creates no journal and grants no
    /// permission to submit orders. Apply the strategy risk profile separately.
    ///
    /// # Errors
    /// Returns an error if the inventory, scope, budgets or current broker definitions are invalid.
    #[expect(clippy::too_many_arguments)]
    pub async fn from_provider(
        broker_account: String,
        token: SecretString,
        journal_path: PathBuf,
        provider: &TBankInstrumentUniverse,
        order_scope: &[InstrumentId],
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        Self::prepare_from_provider(
            broker_account,
            token,
            journal_path,
            provider,
            order_scope.to_vec(),
            timeout_secs,
            max_operation_pages,
            max_age_ns,
        )?
        .await
    }

    // Python must reject local configuration errors before creating an awaitable.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn prepare_from_provider(
        broker_account: String,
        token: SecretString,
        journal_path: PathBuf,
        provider: impl Borrow<TBankInstrumentUniverse> + Send,
        order_scope: Vec<InstrumentId>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<impl Future<Output = anyhow::Result<Self>> + Send> {
        Environment::Production.account_id(&broker_account)?;
        validate_production_scope(
            &provider.borrow().manifests,
            &broker_account,
            &order_scope,
            None,
        )?;
        anyhow::ensure!(
            (1..=100).contains(&max_operation_pages) && (1..=120_000_000_000).contains(&max_age_ns),
            "invalid production reconciliation budget"
        );
        let client = TBankClient::new(Environment::Production, token.clone(), timeout_secs)?;
        Ok(async move {
            let provider = provider.borrow();
            let instruments = provider.verify_all(&client).await?;
            provider.production_execution(
                TBankReconciliationConfig {
                    broker_account,
                    token,
                    journal_path,
                    timeout_secs,
                    max_operation_pages,
                    instruments,
                },
                order_scope,
                max_age_ns,
                get_atomic_clock_realtime().get_time_ns(),
            )
        })
    }
}

impl TBankInstrumentUniverse {
    pub(crate) fn retained_order_terms(
        &self,
        order: &crate::orders::PreparedOrder,
        environment: Environment,
    ) -> anyhow::Result<&DatedTerms> {
        let manifest = self.manifest(&order.instrument())?;
        let mapping = &manifest.mapping;
        let at = order.prepared_at();
        let terms = self.book.resolve(order.instrument(), at, at)?;
        anyhow::ensure!(
            self.broker_fx_environment
                .is_none_or(|env| env == environment)
                && order.listing.is_some()
                && order.matches_contract(&manifest.position_uid, terms.money.price_increment)
                && order.family() == Some(manifest.family)
                && order.uid() == mapping.uid
                && order.price_precision() == mapping.price_precision
                && order.size_precision() == mapping.size_precision
                && order.native_units(1)? == i64::from(mapping.lot_size)
                && terms.id == order.terms_id()
                && terms.money.lot_size == rust_decimal::Decimal::from(mapping.lot_size)
                && terms.money.currency == Currency::RUB(),
            "retained order does not match provider contract"
        );

        if manifest.family == InstrumentFamily::Future {
            order.verify_futures_tick(terms)?;
        }

        if let Some(expected) = order.production_bond_nominal() {
            anyhow::ensure!(
                matches!(terms.money.quotation, QuoteConvention::CleanPercent { nominal, nominal_currency, nominal_fx: None }
                    if nominal == expected && nominal_currency == Currency::RUB()),
                "retained bond nominal mismatch"
            );
        }

        if let Some(expected) = order.production_delivery_nominal() {
            anyhow::ensure!(
                matches!(terms.money.quotation, QuoteConvention::CurrencyPerQuoteNominal { quote_nominal }
                    if quote_nominal == expected),
                "retained delivery nominal mismatch"
            );
        }
        Ok(terms)
    }

    #[cfg(feature = "python")]
    pub(crate) fn production_inventory(&self) -> &[super::InstrumentManifest] {
        &self.manifests
    }

    fn production_execution(
        &self,
        reconciliation: TBankReconciliationConfig,
        order_scope: Vec<InstrumentId>,
        max_age_ns: u64,
        now: UnixNanos,
    ) -> anyhow::Result<TBankProductionExecutionConfig> {
        let instruments = &reconciliation.instruments;
        anyhow::ensure!(
            instruments.len() == self.manifests.len()
                && instruments
                    .iter()
                    .zip(&self.manifests)
                    .all(|(item, manifest)| item.manifest.mapping.instrument
                        == manifest.mapping.instrument),
            "incomplete production verification"
        );

        if instruments
            .first()
            .is_some_and(|item| item.manifest.family == InstrumentFamily::Currency)
        {
            let first = ClassScope::validate_instruments(instruments)?;
            crate::accounts::delivery_asset(first)?;
        }
        let terms = self.execution_terms(instruments, now)?;
        let mut scope = order_scope.into_iter();
        Ok(TBankProductionExecutionConfig {
            reconciliation,
            terms,
            instrument: scope.next().context("empty production order scope")?,
            additional_instruments: scope.collect(),
            max_age_ns,
        })
    }

    pub(crate) fn execution_terms(
        &self,
        instruments: &[VerifiedInstrument],
        now: UnixNanos,
    ) -> anyhow::Result<Vec<DatedTerms>> {
        let mut ids = HashSet::new();

        for item in instruments {
            ids.insert(item.manifest.mapping.instrument);
            let current = self
                .book
                .resolve(item.manifest.mapping.instrument, now, now)?;
            anyhow::ensure!(
                item.observed_at <= now && current.id == item.terms_id,
                "terms changed during execution verification"
            );
            anyhow::ensure!(
                current.money.currency == Currency::RUB(),
                "execution requires RUB settlement"
            );

            if let QuoteConvention::CleanPercent {
                nominal_currency,
                nominal_fx,
                ..
            } = current.money.quotation
            {
                anyhow::ensure!(
                    nominal_currency == Currency::RUB() && nominal_fx.is_none(),
                    "foreign nominal bonds are data only"
                );
            }
        }
        Ok(self
            .book
            .ordered_versions()
            .into_iter()
            .filter(|v| ids.contains(&v.instrument))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::provider::tests::listing;

    #[rstest::rstest]
    fn production_provider_retains_holdings_outside_order_scope_and_preserves_anchor() {
        let mut second = listing();
        second["ticker"] = json!("OTHER");
        second["uid"] = json!("second");
        second["positionUid"] = json!("position-two");
        let rows = vec![listing(), second];
        let (provider, _) = TBankInstrumentUniverse::from_shares(rows.clone(), 10.into()).unwrap();
        let instruments = provider
            .manifests
            .iter()
            .zip(rows)
            .map(|(manifest, row)| {
                manifest
                    .verify_reference(json!({"instrument":row}), &provider.book, 11.into())
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let first = instruments[0].manifest.mapping.instrument;
        let anchor = instruments[1].manifest.mapping.instrument;
        let build = |inventory, scope| {
            provider.production_execution(
                TBankReconciliationConfig {
                    broker_account: "account".into(),
                    token: "test-token".into(),
                    journal_path: PathBuf::from("production.journal"),
                    timeout_secs: 30,
                    max_operation_pages: 10,
                    instruments: inventory,
                },
                scope,
                30_000_000_000,
                12.into(),
            )
        };
        let config = build(instruments.clone(), vec![anchor]).unwrap();
        assert_eq!(config.instrument, anchor);
        assert_eq!(config.equity_order_scope(), vec![anchor]);
        assert_eq!(config.terms.len(), 2);
        assert_eq!(config.reconciliation.instruments.len(), 2);
        let both = build(instruments.clone(), vec![anchor, first]).unwrap();
        assert_eq!(both.instrument, anchor);
        assert_eq!(both.additional_instruments, vec![first]);
        assert!(build(instruments[1..].to_vec(), vec![anchor]).is_err());
    }
}

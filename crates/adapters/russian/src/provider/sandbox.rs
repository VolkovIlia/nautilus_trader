//! Build a sandbox execution inventory from the same catalog used by market data.

use std::{collections::HashSet, path::PathBuf};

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
        TBankReconciliationConfig, TBankSandboxExecutionConfig, reconciliation_ids,
    },
    tbank::{Environment, TBankClient},
};

impl TBankSandboxExecutionConfig {
    /// Reverify the selected listings in caller order, retaining every dated publication
    /// for the selected instruments. No journal or broker account is modified.
    ///
    /// # Errors
    /// Returns an error if the scope, limits or broker identities fail validation.
    #[expect(clippy::too_many_arguments)]
    pub async fn from_provider(
        broker_account: String,
        token: SecretString,
        journal_path: PathBuf,
        provider: &TBankInstrumentUniverse,
        instrument_ids: Option<&[InstrumentId]>,
        timeout_secs: u64,
        max_operation_pages: usize,
        max_age_ns: u64,
    ) -> anyhow::Result<Self> {
        Environment::Sandbox.account_id(&broker_account)?;
        anyhow::ensure!(
            (1..=100).contains(&max_operation_pages),
            "invalid operation page limit"
        );
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid snapshot age"
        );
        let manifests = provider.select(instrument_ids, None)?;
        let first = manifests
            .first()
            .context("empty sandbox execution selection")?;
        reconciliation_ids(manifests.iter().copied())?;
        let equities = manifests
            .iter()
            .all(|m| matches!(m.family, InstrumentFamily::Share | InstrumentFamily::Fund));
        anyhow::ensure!(
            equities
                || manifests.len() == 1
                || manifests
                    .iter()
                    .all(|m| m.family == InstrumentFamily::Currency),
            "unsupported mixed sandbox execution scope"
        );
        let client = TBankClient::new(Environment::Sandbox, token.clone(), timeout_secs)?;
        let instruments = provider
            .verify_manifests(&client, manifests.iter().copied())
            .await?;

        if !equities {
            ClassScope::validate_instruments(&instruments)?;
        }

        if first.family == InstrumentFamily::Currency {
            for item in &instruments {
                crate::accounts::delivery_asset(item)?;
            }
        }
        let terms =
            provider.sandbox_terms(&instruments, get_atomic_clock_realtime().get_time_ns())?;
        Ok(Self {
            reconciliation: TBankReconciliationConfig {
                broker_account,
                token,
                journal_path,
                timeout_secs,
                max_operation_pages,
                instruments,
            },
            terms,
            max_age_ns,
        })
    }
}

impl TBankInstrumentUniverse {
    pub(super) fn sandbox_terms(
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
                "terms changed during sandbox verification"
            );
            anyhow::ensure!(
                current.money.currency == Currency::RUB(),
                "sandbox execution requires RUB settlement"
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

//! Build a sandbox execution inventory from the same catalog used by market data.

use std::path::PathBuf;

use anyhow::Context;
use nautilus_core::{string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::identifiers::InstrumentId;

use super::{InstrumentFamily, TBankInstrumentUniverse, TermsBook};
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
        Self::from_providers(
            broker_account,
            token,
            journal_path,
            &[(provider, instrument_ids)],
            timeout_secs,
            max_operation_pages,
            max_age_ns,
        )
        .await
    }

    /// Build one account inventory from ordered provider selections. Each provider
    /// keeps its own reference checks and dated publications, including on restart.
    /// Use `None` to include all instruments of a provider.
    ///
    /// # Errors
    /// Returns an error if a selection is empty, identities overlap, the combined
    /// scope is unsupported, or broker verification or terms validation fails.
    pub async fn from_providers(
        broker_account: String,
        token: SecretString,
        journal_path: PathBuf,
        providers: &[(&TBankInstrumentUniverse, Option<&[InstrumentId]>)],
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
        let mut selections = Vec::with_capacity(providers.len());
        let mut manifests = Vec::new();

        for &(provider, ids) in providers {
            let selected = provider.select(ids, None)?;
            anyhow::ensure!(!selected.is_empty(), "empty sandbox execution selection");
            let start = manifests.len();
            manifests.extend(selected);
            selections.push((provider, start..manifests.len()));
        }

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
                || manifests.iter().all(|m| matches!(
                    m.family,
                    InstrumentFamily::Future | InstrumentFamily::Option
                ))
                || manifests
                    .iter()
                    .all(|m| m.family == InstrumentFamily::Currency),
            "unsupported mixed sandbox execution scope"
        );
        let client = TBankClient::new(Environment::Sandbox, token.clone(), timeout_secs)?;
        let mut instruments = Vec::with_capacity(manifests.len());

        for (provider, range) in &selections {
            instruments.extend(
                provider
                    .verify_manifests(&client, manifests[range.clone()].iter().copied())
                    .await?,
            );
        }

        if !equities {
            ClassScope::validate_sandbox_scope(&instruments)?;
        }

        if first.family == InstrumentFamily::Currency {
            for item in &instruments {
                crate::accounts::delivery_asset(item)?;
            }
        }
        // Resolve every publication at the same instant after the last broker call.
        let now = get_atomic_clock_realtime().get_time_ns();
        let mut terms = Vec::new();

        for (provider, range) in selections {
            terms.extend(provider.execution_terms(&instruments[range], now)?);
        }

        if providers.len() > 1 {
            TermsBook::new(terms.clone())?;
        }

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

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::provider::tests::listing;

    #[tokio::test]
    async fn sandbox_providers_reject_overlapping_inventory_before_io() {
        let (first, _) = TBankInstrumentUniverse::from_shares(vec![listing()], 10.into()).unwrap();
        let mut row = listing();
        row["classCode"] = json!("TQTF");
        row["uid"] = json!("other");
        let (other, _) = TBankInstrumentUniverse::from_shares(vec![row], 20.into()).unwrap();

        for (next, message) in [
            (&first, "duplicate reconciliation instrument"),
            (&other, "ambiguous position UID"),
        ] {
            let error = TBankSandboxExecutionConfig::from_providers(
                "demo".into(),
                "test-token".into(),
                PathBuf::from("orders.journal"),
                &[(&first, None), (next, None)],
                30,
                10,
                30_000_000_000,
            )
            .await
            .unwrap_err();
            assert!(error.to_string().contains(message));
        }
    }
}

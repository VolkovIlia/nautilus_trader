//! Build a sandbox execution inventory from the same catalog used by market data.

use std::path::PathBuf;

use anyhow::Context;
use nautilus_core::{string::secret::SecretString, time::get_atomic_clock_realtime};
use nautilus_model::identifiers::InstrumentId;

use super::{InstrumentFamily, TBankInstrumentUniverse};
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
        let instruments = provider
            .verify_manifests(&client, manifests.iter().copied())
            .await?;

        if !equities {
            ClassScope::validate_sandbox_scope(&instruments)?;
        }

        if first.family == InstrumentFamily::Currency {
            for item in &instruments {
                crate::accounts::delivery_asset(item)?;
            }
        }
        let terms =
            provider.execution_terms(&instruments, get_atomic_clock_realtime().get_time_ns())?;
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

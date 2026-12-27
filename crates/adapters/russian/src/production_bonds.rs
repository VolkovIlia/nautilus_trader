// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Per-issue accrued interest for the production cash execution client.

use std::{
    collections::HashMap,
    sync::{Arc, RwLock},
    time::Duration,
};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_live::task::TaskGroup;
use nautilus_model::{financial::TermsBook, identifiers::InstrumentId, types::Currency};
use rust_decimal::Decimal;

use crate::{
    orders::PreparedOrder,
    production_cash::ProductionOrderPreview,
    provider::{InstrumentFamily, VerifiedInstrument},
    tbank::TBankClient,
};

#[derive(Debug)]
struct Reference {
    instrument: VerifiedInstrument,
    changed_at: UnixNanos,
}

#[derive(Clone, Debug)]
pub(crate) struct BondReferences {
    rows: Arc<RwLock<HashMap<InstrumentId, Reference>>>,
    max_age_ns: u64,
}

impl BondReferences {
    pub(crate) fn start(
        client: TBankClient,
        instruments: &[VerifiedInstrument],
        book: Arc<TermsBook>,
        max_age_ns: u64,
        tasks: &TaskGroup,
    ) -> anyhow::Result<Self> {
        let references = Self {
            rows: Arc::default(),
            max_age_ns,
        };
        let bonds = instruments
            .iter()
            .filter(|item| {
                item.manifest.family == InstrumentFamily::Bond
                    && item.production_bond_nominal().is_ok()
            })
            .cloned()
            .collect::<Vec<_>>();

        if !bonds.is_empty() {
            for bond in &bonds {
                // Missing ACI blocks this issue until a successful refresh. It
                // must not disable cancellation or recovery of unrelated issues.
                if let Err(e) = references.update(bond, bond.clone()) {
                    log::warn!(
                        "Initial bond reference unavailable for {}: {e:#}",
                        bond.manifest.mapping.instrument
                    );
                }
            }
            let generation = references.clone();
            let cancel = tasks.cancellation_token();
            let interval = Duration::from_nanos(max_age_ns / 2).max(Duration::from_secs(1));
            tasks.spawn_named("tbank-bond-references", async move {
                loop {
                    for bond in &bonds {
                        let result = tokio::select! {
                            biased;
                            () = cancel.cancelled() => return,
                            refreshed = bond.refreshed(&client, &book) => refreshed,
                        };

                        if let Err(e) = result.and_then(|row| generation.update(bond, row)) {
                            let id = bond.manifest.mapping.instrument;
                            log::warn!("T-Bank bond reference unavailable for {id}: {e:#}");

                            if let Ok(mut rows) = generation.rows.write() {
                                rows.remove(&id);
                            }
                        }
                    }
                    tokio::select! {
                        () = cancel.cancelled() => return,
                        () = tokio::time::sleep(interval) => {}
                    }
                }
            })?;
        }
        Ok(references)
    }

    fn update(
        &self,
        original: &VerifiedInstrument,
        next: VerifiedInstrument,
    ) -> anyhow::Result<()> {
        let id = original.manifest.mapping.instrument;
        let accrued = next.bond_accrued()?;
        anyhow::ensure!(
            next.manifest.mapping.instrument == id
                && next.manifest.mapping.uid == original.manifest.mapping.uid
                && next.manifest.position_uid == original.manifest.position_uid
                && next.terms_id == original.terms_id
                && next.min_price_increment == original.min_price_increment
                && next.production_bond_nominal()? == original.production_bond_nominal()?
                && accrued >= Decimal::ZERO
                && next.observed_at >= original.observed_at,
            "production bond identity or terms changed"
        );
        let mut rows = self
            .rows
            .write()
            .map_err(|_| anyhow::anyhow!("bond reference lock poisoned"))?;
        let mut changed_at = next.observed_at;

        if let Some(prior) = rows.get(&id) {
            anyhow::ensure!(
                prior.instrument.observed_at <= next.observed_at,
                "bond reference moved backwards"
            );

            if prior.instrument.bond_accrued()? == accrued {
                changed_at = prior.changed_at;
            }
        }
        rows.insert(
            id,
            Reference {
                instrument: next,
                changed_at,
            },
        );
        Ok(())
    }

    pub(crate) fn current(
        &self,
        id: InstrumentId,
        at: UnixNanos,
        command_at: Option<UnixNanos>,
    ) -> anyhow::Result<VerifiedInstrument> {
        let rows = self
            .rows
            .read()
            .map_err(|_| anyhow::anyhow!("bond reference lock poisoned"))?;
        let row = rows.get(&id).context("missing production bond reference")?;
        anyhow::ensure!(
            command_at.is_none_or(|ts| row.changed_at <= ts && ts <= at)
                && at
                    .as_u64()
                    .checked_sub(row.instrument.observed_at.as_u64())
                    .is_some_and(|age| age <= self.max_age_ns),
            "production bond accrued interest reference changed or is stale"
        );
        Ok(row.instrument.clone())
    }
}

pub(crate) fn verify_accrued(
    instrument: &VerifiedInstrument,
    order: &PreparedOrder,
    quote: &ProductionOrderPreview,
) -> anyhow::Result<()> {
    let accrued = instrument.bond_accrued()?;
    let quoted = quote
        .accrued_interest
        .context("missing quoted accrued interest")?;
    anyhow::ensure!(
        order.matches_listing(instrument)
            && order.production_bond_nominal() == Some(instrument.production_bond_nominal()?)
            && accrued >= Decimal::ZERO
            && quoted.currency == Currency::RUB()
            && quote.lots == order.lots()
            && quoted.as_decimal()
                == accrued
                    .checked_mul(Decimal::from(order.native_units(order.lots())?))
                    .context("bond accrued interest overflow")?,
        "broker estimate conflicts with bond reference"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[rstest::rstest]
    fn refresh_tracks_accrued_changes_per_issue_and_rejects_stale_terms() {
        let references = BondReferences {
            rows: Arc::default(),
            max_age_ns: 10,
        };
        let (mut first, _) = crate::orders::tests::fixture();
        first.manifest.family = InstrumentFamily::Bond;
        first.manifest.mapping.lot_size = 1;
        first.source = json!({"instrument":{
            "nominal":{"currency":"rub","units":"1000"},
            "initialNominal":{"currency":"rub","units":"1000"},
            "aciValue":{"currency":"rub","units":"2"},
            "floatingCouponFlag":false,"perpetualFlag":false,"amortizationFlag":false
        }});
        let id = first.manifest.mapping.instrument;
        let mut second = first.clone();
        let other = InstrumentId::from("SECOND.MOEX");
        second.manifest.mapping.instrument = other;
        second.manifest.mapping.uid = "second".into();
        second.manifest.position_uid = "second-pos".into();
        references.update(&first, first.clone()).unwrap();
        references.update(&second, second.clone()).unwrap();
        assert!(references.current(id, 21.into(), None).is_err());
        let mut next = first.clone();
        next.observed_at = 19.into();
        references.update(&first, next.clone()).unwrap();
        references.current(id, 28.into(), Some(18.into())).unwrap();
        assert!(references.current(other, 28.into(), None).is_err());
        next.observed_at = 25.into();
        next.source["instrument"]["aciValue"]["units"] = json!("3");
        references.update(&first, next.clone()).unwrap();
        assert!(references.current(id, 28.into(), Some(24.into())).is_err());
        let refreshed = references.current(id, 28.into(), Some(25.into())).unwrap();
        assert_eq!(refreshed.bond_accrued().unwrap(), Decimal::from(3));
        assert!(references.update(&first, first.clone()).is_err());
        assert!(references.update(&first, second).is_err());
        next.terms_id = "other".into();
        assert!(references.update(&first, next).is_err());
    }
}

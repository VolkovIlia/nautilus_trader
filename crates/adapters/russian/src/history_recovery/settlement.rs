//! Evidence for production contracts whose notional need not appear in cash.

use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_core::UnixNanos;
use nautilus_model::{
    enums::OrderSide,
    financial::{MarginRates, MoneyTerms, QuantityUnit, QuoteConvention, TermsBook},
    instruments::{Instrument, InstrumentAny},
    types::Currency,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{HistoricalSpotExecution, ReconciledSpotHistory};
use crate::provider::{InstrumentFamily, VerifiedInstrument};

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ContractSettlement {
    family: InstrumentFamily,
    uid: String,
    position_uid: String,
    terms_id: String,
    lot_size: u32,
    increment: Decimal,
    tick_value: Decimal,
    requested_units: i64,
    payment_nanos: i128,
    pub(super) fee_id: Option<String>,
}

impl ContractSettlement {
    pub(super) fn capture(
        item: &VerifiedInstrument,
        book: &TermsBook,
        at: UnixNanos,
        requested_units: i64,
        payment_nanos: i128,
    ) -> anyhow::Result<Self> {
        let manifest = &item.manifest;
        let terms = book.resolve(manifest.mapping.instrument, at, at)?;
        let money = if manifest.family == InstrumentFamily::Option {
            crate::provider::premium_terms(manifest, terms.money)?
        } else {
            terms.money
        };
        let QuoteConvention::Points { tick_value } = money.quotation else {
            anyhow::bail!("missing historical monetary tick");
        };
        Ok(Self {
            family: manifest.family,
            uid: manifest.mapping.uid.clone(),
            position_uid: manifest.position_uid.clone(),
            terms_id: terms.id.clone(),
            lot_size: manifest.mapping.lot_size,
            increment: money.price_increment,
            tick_value,
            requested_units,
            payment_nanos,
            fee_id: None,
        })
    }

    fn verify_payment(&self, execution: &HistoricalSpotExecution) -> anyhow::Result<()> {
        if let Some(terms) = &execution.opening {
            anyhow::ensure!(
                terms.family == self.family
                    && terms.uid == self.uid
                    && terms.position_uid == self.position_uid
                    && terms.lot_size == self.lot_size
                    && terms.requested_units == self.requested_units,
                "opening order disagrees with contract settlement"
            );
        }
        let money = MoneyTerms {
            currency: Currency::RUB(),
            lot_size: Decimal::from(self.lot_size),
            quantity_increment: Decimal::ONE,
            price_increment: self.increment,
            quotation: QuoteConvention::Points {
                tick_value: self.tick_value,
            },
            margin: MarginRates::default(),
        };
        let mut total = 0_i128;

        for trade in &execution.trades {
            anyhow::ensure!(
                trade.units > 0
                    && trade.units.checked_rem(i64::from(self.lot_size)) == Some(0)
                    && (self.family == InstrumentFamily::Future || trade.price_nanos > 0),
                "invalid historical contract lot or premium"
            );
            let value = money.consideration(
                Decimal::try_from_i128_with_scale(trade.price_nanos, 9)?,
                Decimal::from(trade.units),
                QuantityUnit::Native,
            )?;
            total = match execution.side {
                OrderSide::Buy => total.checked_sub(value.amount_nanos),
                OrderSide::Sell => total.checked_add(value.amount_nanos),
            }
            .context("historical settlement overflow")?;
        }
        anyhow::ensure!(
            total == self.payment_nanos,
            "historical contract payment changed"
        );
        Ok(())
    }

    pub(super) fn verify_native(&self, instrument: &InstrumentAny) -> anyhow::Result<()> {
        anyhow::ensure!(
            matches!(
                (self.family, instrument),
                (InstrumentFamily::Future, InstrumentAny::FuturesContract(_))
                    | (InstrumentFamily::Option, InstrumentAny::OptionContract(_))
            ) && instrument
                .lot_size()
                .is_some_and(|lot| lot.as_decimal() == Decimal::from(self.lot_size))
                && instrument
                    .multiplier()
                    .as_decimal()
                    .checked_mul(self.increment)
                    == Some(self.tick_value),
            "native contract differs from historical settlement"
        );
        Ok(())
    }
}

impl HistoricalSpotExecution {
    // Before contract settlement terms were retained, mixed histories did
    // not distinguish a security from a derivative in the execution row.
    pub(super) fn permits_variation_margin(&self, legacy: bool) -> bool {
        if let Some(contract) = &self.contract {
            return contract.family == InstrumentFamily::Future;
        }
        legacy && self.bond_cash.is_none()
    }

    fn settlement_cash(&self) -> anyhow::Result<i128> {
        if let Some(contract) = &self.contract {
            contract.verify_payment(self)?;
            // Futures notional checks trade economics, but only clearing
            // changes the wallet. A premium option settles on execution.
            return Ok(if contract.family == InstrumentFamily::Future {
                0
            } else {
                contract.payment_nanos
            });
        }

        if let Some(terms) = &self.opening {
            anyhow::ensure!(
                matches!(
                    terms.family,
                    InstrumentFamily::Share | InstrumentFamily::Fund | InstrumentFamily::Bond
                ) && (terms.family == InstrumentFamily::Bond) == self.bond_cash.is_some(),
                "missing or conflicting historical settlement terms"
            );
        }
        let amount = if let Some(bond) = self.bond_cash {
            bond.dirty()?
        } else {
            self.trades.iter().try_fold(0_i128, |sum, trade| {
                anyhow::ensure!(trade.price_nanos > 0, "invalid security trade price");
                trade
                    .price_nanos
                    .checked_mul(i128::from(trade.units))
                    .and_then(|value| sum.checked_add(value))
                    .context("security consideration overflow")
            })?
        };

        match self.side {
            OrderSide::Buy => amount.checked_neg().context("security payment overflow"),
            OrderSide::Sell => Ok(amount),
        }
    }
}

impl ReconciledSpotHistory {
    pub(super) fn same_executions(&self, next: &Self) -> bool {
        self.executions.len() == next.executions.len()
            && self
                .executions
                .iter()
                .zip(&next.executions)
                .all(|(prior, fresh)| {
                    let full = !next.orders.is_empty();
                    // Only legacy contract histories may lack both sets of terms.
                    if prior.contract.is_none()
                        && prior.opening.is_none()
                        && fresh.contract.is_some()
                        && self.contract_postings.is_some()
                        && self.transfers.is_some()
                    {
                        let mut legacy = fresh.clone();
                        legacy.contract = None;
                        return prior.matches_opening(&legacy, full);
                    }
                    prior.matches_opening(fresh, full)
                })
    }

    pub(super) fn contract_fee_ids(&self) -> impl Iterator<Item = &String> {
        self.executions
            .iter()
            .filter_map(|row| row.contract.as_ref()?.fee_id.as_ref())
    }

    pub(super) fn legacy_contract_opening(&self) -> bool {
        self.executions
            .iter()
            .all(|row| row.contract.is_none() && row.opening.is_none())
    }

    // Reconstruct from the signed transfers and income already verified by
    // the journal. Never use the stored wallet or positions as a starting point.
    pub(super) fn verify_contract_ledger(&self, mut cash: i128) -> anyhow::Result<()> {
        let legacy = self.legacy_contract_opening();
        let mut listings = HashMap::new();
        let mut positions = HashMap::<_, Decimal>::new();

        for posting in self.variation_margin_postings()? {
            cash = cash
                .checked_add(posting.amount_nanos)
                .context("clearing cash overflow")?;
        }

        for execution in &self.executions {
            // A verified production opening has one listing and one set
            // of execution terms per instrument. Prices, quantities,
            // fees and order identities belong to individual trades.
            let listing = execution.contract.as_ref().map(|terms| {
                (
                    terms.family,
                    &terms.uid,
                    &terms.position_uid,
                    &terms.terms_id,
                    terms.lot_size,
                    terms.increment,
                    terms.tick_value,
                )
            });
            anyhow::ensure!(
                listings
                    .insert(execution.instrument_id, listing)
                    .is_none_or(|prior| prior == listing),
                "conflicting contract listing or terms in opening history"
            );
            anyhow::ensure!(
                execution.commission_nanos >= 0,
                "negative historical commission"
            );
            let units = positions.entry(execution.instrument_id).or_default();
            for trade in &execution.trades {
                let quantity = Decimal::from(trade.units);
                *units = match execution.side {
                    OrderSide::Buy => units.checked_add(quantity),
                    OrderSide::Sell => units.checked_sub(quantity),
                }
                .context("historical contract inventory overflow")?;
            }

            if !legacy {
                cash = cash
                    .checked_add(execution.settlement_cash()?)
                    .and_then(|value| value.checked_sub(execution.commission_nanos))
                    .context("historical contract cash overflow")?;
            }
        }
        positions.retain(|_, units| !units.is_zero());
        anyhow::ensure!(
            positions == self.positions,
            "contract positions differ from retained trades"
        );
        // Legacy journals still require broker replay for cash verification.
        anyhow::ensure!(
            legacy || cash == self.cash_nanos,
            "contract cash differs from retained executions and postings"
        );
        Ok(())
    }

    pub(crate) fn verify_contract_payments(&self) -> anyhow::Result<()> {
        for execution in &self.executions {
            if let Some(contract) = &execution.contract {
                contract.verify_payment(execution)?;
            }
        }
        Ok(())
    }

    pub(super) fn validate_contract_operations(&self) -> anyhow::Result<()> {
        let mut fees = HashSet::new();

        for execution in &self.executions {
            let Some(contract) = &execution.contract else {
                continue;
            };
            let lot = i64::from(contract.lot_size);
            let units = execution
                .trades
                .iter()
                .try_fold(0_i64, |sum, trade| sum.checked_add(trade.units));
            anyhow::ensure!(
                self.transfers.is_some()
                    && self.contract_postings.is_some()
                    && execution.bond_cash.is_none()
                    && matches!(
                        contract.family,
                        InstrumentFamily::Future | InstrumentFamily::Option
                    )
                    && !contract.uid.trim().is_empty()
                    && !contract.position_uid.trim().is_empty()
                    && !contract.terms_id.trim().is_empty()
                    && lot > 0
                    && contract.requested_units > 0
                    && contract.requested_units % lot == 0
                    && units.is_some_and(|value| value <= contract.requested_units)
                    && execution.commission_nanos >= 0
                    && (execution.commission_nanos > 0) == contract.fee_id.is_some(),
                "invalid contract settlement evidence"
            );

            if let Some(id) = &contract.fee_id {
                anyhow::ensure!(
                    !id.trim().is_empty()
                        && fees.insert(id)
                        && !self.orders.contains_key(id)
                        && !self
                            .contract_postings
                            .as_ref()
                            .is_some_and(|rows| rows.contains_key(id)),
                    "duplicate contract fee operation"
                );
            }
        }
        anyhow::ensure!(
            self.transfers
                .iter()
                .flatten()
                .map(|row| &row.operation_id)
                .chain(self.dividends.iter().map(|row| &row.operation_id))
                .chain(self.bond_coupons.iter().map(|row| &row.operation_id))
                .all(|id| !fees.contains(id)),
            "contract fee overlaps cash operation"
        );
        Ok(())
    }

    pub(super) fn verify_contract_listings(
        &self,
        instruments: &[VerifiedInstrument],
    ) -> anyhow::Result<()> {
        for execution in &self.executions {
            let Some(contract) = &execution.contract else {
                continue;
            };
            let item = instruments
                .iter()
                .find(|item| item.manifest.mapping.instrument == execution.instrument_id)
                .context("missing contract settlement listing")?;
            let manifest = &item.manifest;
            anyhow::ensure!(
                manifest.family == contract.family
                    && manifest.mapping.uid == contract.uid
                    && manifest.position_uid == contract.position_uid
                    && manifest.mapping.lot_size == contract.lot_size
                    && item.terms_id == contract.terms_id
                    && (contract.family != InstrumentFamily::Option
                        || manifest
                            .expected_underlying_units
                            .and_then(|units| units.checked_mul(contract.increment))
                            == Some(contract.tick_value)),
                "listing differs from historical contract settlement"
            );
        }
        Ok(())
    }
}

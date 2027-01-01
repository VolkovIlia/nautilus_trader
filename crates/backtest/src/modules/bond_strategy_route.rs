// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Explicit evidence boundary for strategy-originated bond commands.

use std::collections::BTreeMap;

use anyhow::Context;
pub use nautilus_common::messages::execution::bond::{
    BondDaySchedule, BondDaySession, BondExecutionCandidate, BondStrategyEvidence,
    BondSubmissionEvidence,
};
use nautilus_common::messages::execution::{CancelOrder, SubmitOrder, bond::NativeBondExecution};
use nautilus_core::{UUID4, UnixNanos};
use nautilus_model::{
    enums::BookType,
    financial::{DatedTerms, ExactMoney, PublishedBondQuote, ReservedBondOrder, TermsBook},
    identifiers::{ClientId, InstrumentId, StrategyId, TradeId},
    instruments::Bond,
    types::{Currency, Price},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::dated_mixed::MixedBondSettlementEvidence;

/// Point-in-time economics for one dedicated strategy and bond.
/// The fee is charged once per order on the first successful slice.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondStrategyReplayConfig {
    pub schema: String,
    pub dataset: String,
    pub strategy_id: StrategyId,
    pub client_id: Option<ClientId>,
    pub book_type: BookType,
    pub opening: ExactMoney,
    pub terms: Vec<DatedTerms>,
    pub settlements: Vec<MixedBondSettlementEvidence>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub day_sessions: Vec<BondDaySession>,
    pub order_fee: ExactMoney,
    pub fee_available_at: UnixNanos,
    pub fee_source_sha256: String,
    pub max_depth_age_ns: u64,
    #[serde(default)]
    pub partial: bool,
    pub equity_sampling: Option<BondStrategySamplingConfig>,
}

/// Marks for non-streaming opening, UTC day boundary and closing valuations.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondStrategySamplingConfig {
    pub marks: Vec<PublishedBondQuote>,
    pub max_age_ns: u64,
}

pub(crate) struct ReplayEvidence {
    book: TermsBook,
    instrument: InstrumentId,
    settlements: BTreeMap<UnixNanos, MixedBondSettlementEvidence>,
    schedule: Option<BondDaySchedule>,
    fee: ExactMoney,
    source: String,
    max_age_ns: u64,
    partial: bool,
}

impl BondStrategyReplayConfig {
    pub(crate) fn evidence(&self, bond: &Bond) -> anyhow::Result<ReplayEvidence> {
        anyhow::ensure!(
            self.schema == "nautilus-bond-strategy-replay/v1"
                && !self.strategy_id.is_external()
                && matches!(self.book_type, BookType::L1_MBP | BookType::L3_MBO)
                && self.opening.currency == Currency::RUB()
                && self.order_fee.currency == self.opening.currency
                && self.order_fee.amount_nanos >= 0
                && bond.currency() == self.opening.currency
                && self.max_depth_age_ns <= 120_000_000_000
                && !self.fee_available_at.is_zero()
                && self.fee_source_sha256.len() == 64
                && self
                    .fee_source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                && self.terms.iter().all(|t| t.instrument == bond.id())
                && !self.settlements.is_empty(),
            "invalid bond strategy replay configuration"
        );
        let book = TermsBook::new(self.terms.clone())?;
        bond.validate_definition(&book)?;
        let mut settlements = BTreeMap::new();
        for row in &self.settlements {
            anyhow::ensure!(
                row.instrument == bond.id()
                    && !row.available_at.is_zero()
                    && row.available_at <= row.trade_at
                    && row.trade_at < row.settlement_at
                    && self.fee_available_at <= row.trade_at
                    && row.accrued_per_bond >= Decimal::ZERO
                    && row.accrual_source_sha256.len() == 64
                    && row
                        .accrual_source_sha256
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                    && book
                        .resolve(row.instrument, row.settlement_at, row.trade_at)?
                        .id
                        == row.terms_id
                    && settlements.insert(row.trade_at, row.clone()).is_none(),
                "invalid or duplicate bond settlement evidence"
            );
        }
        let schedule = (!self.day_sessions.is_empty())
            .then(|| BondDaySchedule::new(bond.id(), self.day_sessions.clone()))
            .transpose()?;
        Ok(ReplayEvidence {
            schedule,
            book,
            instrument: bond.id(),
            settlements,
            fee: self.order_fee,
            source: self.fee_source_sha256.clone(),
            max_age_ns: self.max_depth_age_ns,
            partial: self.partial,
        })
    }
}

impl ReplayEvidence {
    fn quote(&self, now: UnixNanos, price: Price) -> anyhow::Result<PublishedBondQuote> {
        let row = self
            .settlements
            .get(&now)
            .context("missing bond settlement evidence at command time")?;
        Ok(row.quote(price.as_decimal()))
    }
}

impl BondStrategyEvidence for ReplayEvidence {
    fn day_schedule(&self) -> Option<&BondDaySchedule> {
        self.schedule.as_ref()
    }

    fn limit_terms(
        &self,
        instrument: InstrumentId,
        price: Price,
        now: UnixNanos,
    ) -> anyhow::Result<(&TermsBook, PublishedBondQuote, ExactMoney)> {
        anyhow::ensure!(instrument == self.instrument, "wrong bond issue");
        Ok((&self.book, self.quote(now, price)?, self.fee))
    }

    fn submission(
        &self,
        command: &SubmitOrder,
        now: UnixNanos,
    ) -> anyhow::Result<BondSubmissionEvidence> {
        anyhow::ensure!(command.instrument_id == self.instrument, "wrong bond issue");
        Ok(BondSubmissionEvidence {
            quote: self.quote(now, command.order_init.price.context("missing bond limit")?)?,
            fee_bound: self.fee,
            source_sha256: self.source.clone(),
        })
    }

    fn replacement(
        &self,
        order: &ReservedBondOrder,
        price: Price,
        _: Decimal,
        now: UnixNanos,
    ) -> anyhow::Result<PublishedBondQuote> {
        anyhow::ensure!(order.bond.id() == self.instrument, "wrong bond replacement");
        self.quote(now, price)
    }

    fn cancellation(&self, command: &CancelOrder) -> anyhow::Result<String> {
        anyhow::ensure!(
            command.instrument_id == self.instrument,
            "wrong bond cancellation"
        );
        Ok(self.source.clone())
    }

    fn automatic_execution_enabled(&self) -> bool {
        true
    }

    fn partial_execution_enabled(&self) -> bool {
        self.partial
    }

    fn execution(
        &self,
        candidate: &BondExecutionCandidate<'_>,
    ) -> anyhow::Result<Option<NativeBondExecution>> {
        let Some(row) = self.settlements.get(&candidate.now) else {
            return Ok(None);
        };
        let order = candidate.reservation;
        let quote = row.quote(candidate.clean_price.as_decimal());
        anyhow::ensure!(
            candidate.instrument == self.instrument
                && order.limit.settlement_at == quote.settlement_at
                && order.limit.terms_id == quote.terms_id
                && order.limit.accrued_per_bond == quote.accrued_per_bond
                && order.limit.accrual_source_sha256 == quote.accrual_source_sha256
                && order.fee_bound.currency == self.fee.currency
                && (order.fee_bound == self.fee || order.fee_bound.amount_nanos == 0),
            "bond settlement or fee changed during replay"
        );
        let key = serde_json::to_vec(&(
            "bond-slice",
            self.instrument,
            candidate.client_order_id,
            order.reservation_sequence,
            order.delta,
            candidate.quantity,
            &quote,
            order.fee_bound,
        ))?;
        let digest = blake3::hash(&key);
        Ok(Some(NativeBondExecution {
            command_id: UUID4::from_bytes(digest.as_bytes()[..16].try_into()?),
            instrument: self.instrument,
            client_order_id: candidate.client_order_id,
            trade_id: TradeId::new_checked(format!("sim-{}", &digest.to_hex().as_str()[..32]))?,
            quote,
            commission: order.fee_bound,
            source_sha256: self.source.clone(),
            max_age_ns: self.max_age_ns,
        }))
    }
}

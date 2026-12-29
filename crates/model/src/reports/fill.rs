// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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

use std::fmt::Display;

use nautilus_core::{UUID4, UnixNanos};
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};

use crate::{
    enums::{LiquiditySide, OrderSide},
    identifiers::{
        AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, TradeId, VenueOrderId,
    },
    types::{Money, Price, Quantity},
};

/// Stable account-scoped identity of a fee-only posting for a venue execution.
/// Length prefixes avoid ambiguous concatenation of instrument and trade IDs.
#[must_use]
pub fn deferred_execution_fee_key(instrument_id: InstrumentId, trade_id: TradeId) -> String {
    let instrument = instrument_id.to_string();
    let trade = trade_id.to_string();
    format!(
        "execution.fee.v1:{}:{instrument}{}:{trade}",
        instrument.len(),
        trade.len()
    )
}

/// A fee-only change proposed for an immutable native execution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionFeeChange {
    pub trade_id: TradeId,
    pub previous: Money,
    pub corrected: Money,
}

/// Transport for a verified broker correction into durable staging.
/// Deserializing this value does not authenticate the evidence or authorize
/// applying a correction to live state. The evidence digest identifies the
/// separately retained, authenticated broker proof.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionFeeCorrectionDraft {
    pub client_id: ClientId,
    pub account_id: AccountId,
    pub instrument_id: InstrumentId,
    pub client_order_id: ClientOrderId,
    pub evidence_sha256: String,
    pub verified_at: UnixNanos,
    pub changes: Vec<ExecutionFeeChange>,
}

impl ExecutionFeeCorrectionDraft {
    /// Validate bounded, unique, canonical trade changes.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid digests, empty or duplicate changes, currency
    /// changes and unchanged fees.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.evidence_sha256.len() == 64
                && self
                    .evidence_sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "invalid fee correction evidence digest"
        );
        anyhow::ensure!(
            !self.changes.is_empty() && self.changes.len() <= 4096,
            "invalid fee correction change inventory"
        );
        anyhow::ensure!(
            self.changes
                .windows(2)
                .all(|pair| pair[0].trade_id.as_str() < pair[1].trade_id.as_str()),
            "fee correction trades must be unique and canonically ordered"
        );

        for change in &self.changes {
            anyhow::ensure!(
                change.previous.currency == change.corrected.currency
                    && change.previous != change.corrected,
                "invalid fee correction transition"
            );
        }
        Ok(())
    }
}

/// Represents a fill report of a single order execution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.model", from_py_object)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.model")
)]
pub struct FillReport {
    /// The account ID associated with the position.
    pub account_id: AccountId,
    /// The instrument ID associated with the event.
    pub instrument_id: InstrumentId,
    /// The venue assigned order ID.
    pub venue_order_id: VenueOrderId,
    /// The trade match ID (assigned by the venue).
    pub trade_id: TradeId,
    /// The order side.
    pub order_side: OrderSide,
    /// The last fill quantity for the position.
    pub last_qty: Quantity,
    /// The last fill price for the position.
    pub last_px: Price,
    /// The commission generated from the fill.
    pub commission: Money,
    /// The liquidity side of the execution.
    pub liquidity_side: LiquiditySide,
    /// The cumulative or chunk average execution price when provided by the venue.
    pub avg_px: Option<Decimal>,
    /// The unique identifier for the event.
    pub report_id: UUID4,
    /// UNIX timestamp (nanoseconds) when the event occurred.
    pub ts_event: UnixNanos,
    /// UNIX timestamp (nanoseconds) when the event was initialized.
    pub ts_init: UnixNanos,
    /// The client order ID.
    pub client_order_id: Option<ClientOrderId>,
    /// The position ID (assigned by the venue).
    pub venue_position_id: Option<PositionId>,
    /// Whether the venue settled the account's entire position in the instrument.
    #[serde(
        default,
        deserialize_with = "deserialize_is_settlement",
        skip_serializing_if = "std::ops::Not::not"
    )]
    pub is_settlement: bool,
}

impl FillReport {
    /// Creates a new [`FillReport`] instance with required fields.
    #[expect(clippy::too_many_arguments)]
    #[must_use]
    pub fn new(
        account_id: AccountId,
        instrument_id: InstrumentId,
        venue_order_id: VenueOrderId,
        trade_id: TradeId,
        order_side: OrderSide,
        last_qty: Quantity,
        last_px: Price,
        commission: Money,
        liquidity_side: LiquiditySide,
        client_order_id: Option<ClientOrderId>,
        venue_position_id: Option<PositionId>,
        ts_event: UnixNanos,
        ts_init: UnixNanos,
        report_id: Option<UUID4>,
    ) -> Self {
        Self {
            account_id,
            instrument_id,
            venue_order_id,
            trade_id,
            order_side,
            last_qty,
            last_px,
            commission,
            liquidity_side,
            avg_px: None,
            report_id: report_id.unwrap_or_default(),
            ts_event,
            ts_init,
            client_order_id,
            venue_position_id,
            is_settlement: false,
        }
    }

    /// Checks if the fill has a client order ID.
    #[must_use]
    pub const fn has_client_order_id(&self) -> bool {
        self.client_order_id.is_some()
    }

    /// Utility method to check if the fill has a venue position ID.
    #[must_use]
    pub const fn has_venue_position_id(&self) -> bool {
        self.venue_position_id.is_some()
    }
}

/// Commission authority for a confirmed execution fact. An unknown fee
/// is not a zero fee; an estimate is not an authoritative settlement.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", content = "amount", rename_all = "snake_case")]
pub enum FillCommission {
    Unknown,
    Provisional(Money),
    Final(Money),
}

impl FillCommission {
    /// Whether a new observation advances retained commission authority.
    /// Older or weaker authority is ignored, never used to downgrade a fee.
    ///
    /// # Errors
    /// Returns an error if it encounters currency changes and conflicting final commissions.
    pub fn advances_to(self, new: Self) -> anyhow::Result<bool> {
        use FillCommission::{Final, Provisional, Unknown};

        if self == new {
            return Ok(false);
        }

        match (self, new) {
            (Unknown, Provisional(_) | Final(_)) => Ok(true),
            (Provisional(a), Provisional(b) | Final(b)) => {
                anyhow::ensure!(
                    a.currency == b.currency,
                    "execution commission currency changed"
                );
                Ok(true)
            }
            (Provisional(_) | Final(_), Unknown) | (Final(_), Provisional(_)) => Ok(false),
            (Final(_), Final(_)) => {
                anyhow::bail!("final execution commission changed; explicit correction required")
            }
            (Unknown, Unknown) => Ok(false),
        }
    }
}

/// Confirmed execution with independently stated commission authority.
/// Kept separate from legacy `FillReport` to prevent consumers accidentally
/// treating a provisional commission as a final accounting entry.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(
    feature = "python",
    pyo3::pyclass(module = "nautilus_trader.model", frozen, from_py_object, eq)
)]
#[cfg_attr(
    feature = "python",
    pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.model")
)]
pub struct ExecutionFillFact {
    pub account_id: AccountId,
    pub instrument_id: InstrumentId,
    pub venue_order_id: VenueOrderId,
    pub trade_id: TradeId,
    pub order_side: OrderSide,
    pub last_qty: Quantity,
    pub last_px: Price,
    pub commission: FillCommission,
    pub liquidity_side: LiquiditySide,
    pub client_order_id: Option<ClientOrderId>,
    pub venue_position_id: Option<PositionId>,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

impl ExecutionFillFact {
    /// Compare the immutable execution identity, excluding observation time
    /// and commission authority.
    #[must_use]
    pub fn same_execution(&self, other: &Self) -> bool {
        self.account_id == other.account_id
            && self.instrument_id == other.instrument_id
            && self.venue_order_id == other.venue_order_id
            && self.trade_id == other.trade_id
            && self.order_side == other.order_side
            && self.last_qty == other.last_qty
            && self.last_px == other.last_px
            && self.liquidity_side == other.liquidity_side
            && self.client_order_id == other.client_order_id
            && self.venue_position_id == other.venue_position_id
            && self.ts_event == other.ts_event
    }

    /// Validate execution facts without requiring financial finality.
    ///
    /// # Errors
    /// Returns an error if it encounters empty execution quantity or inconsistent observation
    /// clocks.
    pub fn validate(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.last_qty.non_zero(), "zero execution quantity");
        anyhow::ensure!(
            self.ts_event <= self.ts_init,
            "execution observed before occurrence"
        );
        Ok(())
    }

    /// Legacy reports are authoritative and cannot carry an unknown fee.
    ///
    /// # Errors
    /// Returns an error if it encounters an invalid execution fact or nonfinal commission.
    pub fn into_final_report(self) -> anyhow::Result<FillReport> {
        self.validate()?;
        let FillCommission::Final(commission) = self.commission else {
            anyhow::bail!("final commission authority required");
        };
        Ok(FillReport::new(
            self.account_id,
            self.instrument_id,
            self.venue_order_id,
            self.trade_id,
            self.order_side,
            self.last_qty,
            self.last_px,
            commission,
            self.liquidity_side,
            self.client_order_id,
            self.venue_position_id,
            self.ts_event,
            self.ts_init,
            None,
        ))
    }
}

/// Separate fee authority for one immutable original execution. This is an
/// audit/financial projection, never a new fill or an ordinary fact upgrade.
/// A deserialized record is not proof of broker or transaction authority.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionFeeCorrectionFact {
    pub client_id: ClientId,
    pub client_order_id: ClientOrderId,
    pub original: ExecutionFillFact,
    pub corrected_fee: Money,
    pub evidence_sha256: String,
    pub verified_at: UnixNanos,
    pub account_event_id: UUID4,
    pub recorded_at: UnixNanos,
}

impl ExecutionFeeCorrectionFact {
    /// Prepare all records in canonical draft order. The original source facts
    /// must have been independently authenticated and matched to the order.
    /// No record can be published before the entire correction is durable.
    ///
    /// # Errors
    /// Returns an error if it encounters missing or extra facts, inconsistent identities, changed
    /// final fee predecessors, invalid clocks and invalid correction drafts.
    pub fn prepare_batch(
        draft: &ExecutionFeeCorrectionDraft,
        originals: &[ExecutionFillFact],
        account_event_id: UUID4,
        recorded_at: UnixNanos,
    ) -> anyhow::Result<Vec<Self>> {
        draft.validate()?;
        anyhow::ensure!(
            originals.len() == draft.changes.len(),
            "incomplete fee correction fact inventory"
        );
        anyhow::ensure!(
            recorded_at >= draft.verified_at,
            "stale fee correction recording time"
        );
        draft
            .changes
            .iter()
            .zip(originals)
            .map(|(change, original)| {
                original.validate()?;
                anyhow::ensure!(
                    original.account_id == draft.account_id
                        && original.instrument_id == draft.instrument_id
                        && original.trade_id == change.trade_id
                        && original
                            .client_order_id
                            .is_none_or(|id| id == draft.client_order_id)
                        && original.ts_init <= draft.verified_at
                        && original.commission == FillCommission::Final(change.previous),
                    "fee correction fact disagrees with original execution authority"
                );
                let record = Self {
                    client_id: draft.client_id,
                    client_order_id: draft.client_order_id,
                    original: original.clone(),
                    corrected_fee: change.corrected,
                    evidence_sha256: draft.evidence_sha256.clone(),
                    verified_at: draft.verified_at,
                    account_event_id,
                    recorded_at,
                };
                record.validate_against(draft.client_id, original)?;
                Ok(record)
            })
            .collect()
    }

    /// Require the entire retained correction batch to agree with an
    /// independently refreshed draft, including the immutable proof identity.
    /// Original facts must still be checked against their independent index.
    ///
    /// # Errors
    /// Returns an error if it encounters empty, partial, reordered or conflicting correction
    /// batches.
    pub fn verify_draft_batch(
        draft: &ExecutionFeeCorrectionDraft,
        records: &[Self],
    ) -> anyhow::Result<()> {
        let first = records
            .first()
            .ok_or_else(|| anyhow::anyhow!("empty fee correction fact batch"))?;
        anyhow::ensure!(
            records.len() == draft.changes.len() && records.len() <= 4096,
            "incomplete fee correction fact inventory"
        );
        let originals: Vec<_> = records
            .iter()
            .map(|record| record.original.clone())
            .collect();
        let expected =
            Self::prepare_batch(draft, &originals, first.account_event_id, first.recorded_at)?;
        anyhow::ensure!(
            serde_json::to_value(&expected)? == serde_json::to_value(records)?,
            "retained correction facts differ from refreshed broker draft"
        );
        Ok(())
    }

    /// Check the exact original retained observation. Callers must also
    /// independently check the durable batch and matching account receipt.
    ///
    /// # Errors
    /// Returns an error if it encounters identity, fee, timestamp and evidence inconsistencies.
    pub fn validate_against(
        &self,
        source: ClientId,
        original: &ExecutionFillFact,
    ) -> anyhow::Result<()> {
        original.validate()?;
        anyhow::ensure!(
            self.client_id == source
                && serde_json::to_value(&self.original)? == serde_json::to_value(original)?
                && original
                    .client_order_id
                    .is_none_or(|id| id == self.client_order_id),
            "fee correction record conflicts with retained original fact"
        );
        let FillCommission::Final(previous) = original.commission else {
            anyhow::bail!("fee correction record requires a final original commission");
        };
        anyhow::ensure!(
            previous.currency == self.corrected_fee.currency
                && previous.currency.precision == self.corrected_fee.currency.precision
                && previous != self.corrected_fee,
            "invalid corrected fact fee transition"
        );
        anyhow::ensure!(
            original.ts_init <= self.verified_at && self.verified_at <= self.recorded_at,
            "invalid corrected fact clock"
        );
        anyhow::ensure!(
            self.evidence_sha256.len() == 64
                && self
                    .evidence_sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "invalid corrected fact evidence digest"
        );
        Ok(())
    }

    /// Construct a financial read projection without altering the original.
    /// Never route this as a newly observed execution or ordinary fee upgrade.
    ///
    /// # Errors
    /// Returns an error if it encounters an invalid or foreign original observation.
    pub fn financial_projection(
        &self,
        source: ClientId,
        original: &ExecutionFillFact,
    ) -> anyhow::Result<ExecutionFillFact> {
        self.validate_against(source, original)?;
        let mut projection = original.clone();
        projection.commission = FillCommission::Final(self.corrected_fee);
        projection.ts_init = self.recorded_at;
        Ok(projection)
    }
}

impl crate::data::HasTsInit for ExecutionFillFact {
    fn ts_init(&self) -> UnixNanos {
        self.ts_init
    }
}

impl Display for FillReport {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "FillReport(instrument={}, side={}, qty={}, last_px={}, trade_id={}, venue_order_id={}, commission={}, liquidity={})",
            self.instrument_id,
            self.order_side,
            self.last_qty,
            self.last_px,
            self.trade_id,
            self.venue_order_id,
            self.commission,
            self.liquidity_side,
        )
    }
}

fn deserialize_is_settlement<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    Option::<bool>::deserialize(deserializer).map(Option::unwrap_or_default)
}

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use rstest::*;

    use super::*;
    use crate::{
        enums::{LiquiditySide, OrderSide},
        identifiers::{AccountId, ClientOrderId, InstrumentId, PositionId, TradeId, VenueOrderId},
        types::{Currency, Money, Price, Quantity},
    };

    fn test_fill_report() -> FillReport {
        FillReport::new(
            AccountId::from("SIM-001"),
            InstrumentId::from("AUDUSD.SIM"),
            VenueOrderId::from("1"),
            TradeId::from("1"),
            OrderSide::Buy,
            Quantity::from("100"),
            Price::from("0.80000"),
            Money::new(5.0, Currency::USD()),
            LiquiditySide::Taker,
            Some(ClientOrderId::from("O-19700101-000000-001-001-1")),
            Some(PositionId::from("P-001")),
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(2_000_000_000),
            None,
        )
    }

    #[rstest::rstest]
    fn execution_fact_does_not_convert_unknown_or_provisional_fees() {
        let report = test_fill_report();
        let mut fact = ExecutionFillFact {
            account_id: report.account_id,
            instrument_id: report.instrument_id,
            venue_order_id: report.venue_order_id,
            trade_id: report.trade_id,
            order_side: report.order_side,
            last_qty: report.last_qty,
            last_px: report.last_px,
            commission: FillCommission::Unknown,
            liquidity_side: report.liquidity_side,
            client_order_id: report.client_order_id,
            venue_position_id: report.venue_position_id,
            ts_event: report.ts_event,
            ts_init: report.ts_init,
        };
        assert!(fact.clone().into_final_report().is_err());
        fact.commission = FillCommission::Provisional(report.commission);
        assert!(fact.clone().into_final_report().is_err());
        fact.commission = FillCommission::Final(report.commission);
        let final_report = fact.into_final_report().unwrap();
        assert_eq!(final_report.commission, report.commission);
        assert_eq!(final_report.trade_id, report.trade_id);
    }

    #[rstest::rstest]
    fn corrected_fact_keeps_original_authority_and_rejects_tampering() {
        let report = test_fill_report();
        let original = ExecutionFillFact {
            account_id: report.account_id,
            instrument_id: report.instrument_id,
            venue_order_id: report.venue_order_id,
            trade_id: report.trade_id,
            order_side: report.order_side,
            last_qty: report.last_qty,
            last_px: report.last_px,
            commission: FillCommission::Final(report.commission),
            liquidity_side: report.liquidity_side,
            client_order_id: report.client_order_id,
            venue_position_id: report.venue_position_id,
            ts_event: report.ts_event,
            ts_init: report.ts_init,
        };
        let client = ClientId::from("SIM");
        let corrected = Money::from("8 USD");
        let draft = ExecutionFeeCorrectionDraft {
            client_id: client,
            account_id: original.account_id,
            instrument_id: original.instrument_id,
            client_order_id: original.client_order_id.unwrap(),
            evidence_sha256: "a".repeat(64),
            verified_at: UnixNanos::from(3_000_000_000),
            changes: vec![ExecutionFeeChange {
                trade_id: original.trade_id,
                previous: report.commission,
                corrected,
            }],
        };
        let event_id = UUID4::new();
        let recorded_at = UnixNanos::from(4_000_000_000);
        let records = ExecutionFeeCorrectionFact::prepare_batch(
            &draft,
            std::slice::from_ref(&original),
            event_id,
            recorded_at,
        )
        .unwrap();
        let record: ExecutionFeeCorrectionFact =
            serde_json::from_slice(&serde_json::to_vec(&records[0]).unwrap()).unwrap();
        ExecutionFeeCorrectionFact::verify_draft_batch(&draft, &records).unwrap();
        let mut foreign_proof = draft.clone();
        foreign_proof.evidence_sha256 = "b".repeat(64);
        assert!(ExecutionFeeCorrectionFact::verify_draft_batch(&foreign_proof, &records).is_err());
        let mut mismatched = records;
        mismatched[0].corrected_fee = Money::from("9 USD");
        assert!(ExecutionFeeCorrectionFact::verify_draft_batch(&draft, &mismatched).is_err());
        assert!(ExecutionFeeCorrectionFact::verify_draft_batch(&draft, &[]).is_err());
        let projected = record.financial_projection(client, &original).unwrap();
        assert_eq!(record.account_event_id, event_id);
        assert!(original.same_execution(&projected));
        assert_eq!(
            original.commission,
            FillCommission::Final(report.commission)
        );
        assert_eq!(projected.commission, FillCommission::Final(corrected));
        assert_eq!(projected.ts_init, recorded_at);
        assert!(
            original
                .commission
                .advances_to(projected.commission)
                .is_err()
        );
        assert!(
            record
                .financial_projection(ClientId::from("OTHER"), &original)
                .is_err()
        );
        let mut tampered = record.clone();
        tampered.original.last_px = Price::from("0.70000");
        assert!(tampered.financial_projection(client, &original).is_err());
        let mut tampered = record.clone();
        tampered.evidence_sha256 = "bad".into();
        assert!(tampered.financial_projection(client, &original).is_err());
        let mut tampered = record;
        tampered.corrected_fee = Money::from("8 EUR");
        assert!(tampered.financial_projection(client, &original).is_err());
        assert!(
            ExecutionFeeCorrectionFact::prepare_batch(&draft, &[], event_id, recorded_at).is_err()
        );
        assert!(
            ExecutionFeeCorrectionFact::prepare_batch(
                &draft,
                std::slice::from_ref(&original),
                event_id,
                original.ts_init,
            )
            .is_err()
        );
        let mut stale = draft;
        stale.changes[0].previous = Money::from("6 USD");
        assert!(
            ExecutionFeeCorrectionFact::prepare_batch(
                &stale,
                std::slice::from_ref(&original),
                event_id,
                recorded_at,
            )
            .is_err()
        );
    }

    #[rstest]
    fn test_fill_report_new() {
        let report = test_fill_report();

        assert_eq!(report.account_id, AccountId::from("SIM-001"));
        assert_eq!(report.instrument_id, InstrumentId::from("AUDUSD.SIM"));
        assert_eq!(report.venue_order_id, VenueOrderId::from("1"));
        assert_eq!(report.trade_id, TradeId::from("1"));
        assert_eq!(report.order_side, OrderSide::Buy);
        assert_eq!(report.last_qty, Quantity::from("100"));
        assert_eq!(report.last_px, Price::from("0.80000"));
        assert_eq!(report.commission, Money::new(5.0, Currency::USD()));
        assert_eq!(report.liquidity_side, LiquiditySide::Taker);
        assert_eq!(
            report.client_order_id,
            Some(ClientOrderId::from("O-19700101-000000-001-001-1"))
        );
        assert_eq!(report.venue_position_id, Some(PositionId::from("P-001")));
        assert_eq!(report.ts_event, UnixNanos::from(1_000_000_000));
        assert_eq!(report.ts_init, UnixNanos::from(2_000_000_000));
    }

    #[rstest]
    fn test_fill_report_new_with_generated_report_id() {
        let report = FillReport::new(
            AccountId::from("SIM-001"),
            InstrumentId::from("AUDUSD.SIM"),
            VenueOrderId::from("1"),
            TradeId::from("1"),
            OrderSide::Buy,
            Quantity::from("100"),
            Price::from("0.80000"),
            Money::new(5.0, Currency::USD()),
            LiquiditySide::Taker,
            None,
            None,
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(2_000_000_000),
            None, // No report ID provided, should generate one
        );

        // Should have a generated UUID
        assert_ne!(
            report.report_id.to_string(),
            "00000000-0000-0000-0000-000000000000"
        );
    }

    #[rstest]
    fn test_has_client_order_id() {
        let mut report = test_fill_report();
        assert!(report.has_client_order_id());

        report.client_order_id = None;
        assert!(!report.has_client_order_id());
    }

    #[rstest]
    fn test_has_venue_position_id() {
        let mut report = test_fill_report();
        assert!(report.has_venue_position_id());

        report.venue_position_id = None;
        assert!(!report.has_venue_position_id());
    }

    #[rstest]
    fn test_display() {
        let report = test_fill_report();
        let display_str = format!("{report}");

        assert!(display_str.contains("FillReport"));
        assert!(display_str.contains("AUDUSD.SIM"));
        assert!(display_str.contains("BUY"));
        assert!(display_str.contains("100"));
        assert!(display_str.contains("0.80000"));
        assert!(display_str.contains("5.00 USD"));
        assert!(display_str.contains("TAKER"));
    }

    #[rstest]
    fn test_clone_and_equality() {
        let report1 = test_fill_report();
        let report2 = report1.clone();

        assert_eq!(report1, report2);
    }

    #[rstest]
    fn test_serialization_roundtrip() {
        let original = test_fill_report();

        // Test JSON serialization
        let json = serde_json::to_string(&original).unwrap();
        let deserialized: FillReport = serde_json::from_str(&json).unwrap();
        assert_eq!(original, deserialized);
    }

    #[rstest]
    #[case::missing(None, false)]
    #[case::null(Some(serde_json::Value::Null), false)]
    #[case::settlement(Some(serde_json::Value::Bool(true)), true)]
    fn test_deserialize_is_settlement(
        #[case] value: Option<serde_json::Value>,
        #[case] expected: bool,
    ) {
        let mut json = serde_json::to_value(test_fill_report()).unwrap();
        let object = json.as_object_mut().unwrap();
        object.remove("is_settlement");

        if let Some(value) = value {
            object.insert("is_settlement".to_string(), value);
        }

        let deserialized: FillReport = serde_json::from_value(json).unwrap();

        assert_eq!(deserialized.is_settlement, expected);
    }

    #[rstest]
    fn test_fill_report_with_different_liquidity_sides() {
        let maker_report = FillReport::new(
            AccountId::from("SIM-001"),
            InstrumentId::from("AUDUSD.SIM"),
            VenueOrderId::from("1"),
            TradeId::from("1"),
            OrderSide::Buy,
            Quantity::from("100"),
            Price::from("0.80000"),
            Money::new(2.0, Currency::USD()),
            LiquiditySide::Maker,
            None,
            None,
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(2_000_000_000),
            None,
        );

        let taker_report = FillReport::new(
            AccountId::from("SIM-001"),
            InstrumentId::from("AUDUSD.SIM"),
            VenueOrderId::from("2"),
            TradeId::from("2"),
            OrderSide::Sell,
            Quantity::from("100"),
            Price::from("0.80000"),
            Money::new(5.0, Currency::USD()),
            LiquiditySide::Taker,
            None,
            None,
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(2_000_000_000),
            None,
        );

        assert_eq!(maker_report.liquidity_side, LiquiditySide::Maker);
        assert_eq!(taker_report.liquidity_side, LiquiditySide::Taker);
        assert_ne!(maker_report, taker_report);
    }

    #[rstest]
    fn test_fill_report_with_different_order_sides() {
        let buy_report = FillReport::new(
            AccountId::from("SIM-001"),
            InstrumentId::from("AUDUSD.SIM"),
            VenueOrderId::from("1"),
            TradeId::from("1"),
            OrderSide::Buy,
            Quantity::from("100"),
            Price::from("0.80000"),
            Money::new(5.0, Currency::USD()),
            LiquiditySide::Taker,
            None,
            None,
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(2_000_000_000),
            None,
        );

        let sell_report = FillReport::new(
            AccountId::from("SIM-001"),
            InstrumentId::from("AUDUSD.SIM"),
            VenueOrderId::from("1"),
            TradeId::from("1"),
            OrderSide::Sell,
            Quantity::from("100"),
            Price::from("0.80000"),
            Money::new(5.0, Currency::USD()),
            LiquiditySide::Taker,
            None,
            None,
            UnixNanos::from(1_000_000_000),
            UnixNanos::from(2_000_000_000),
            None,
        );

        assert_eq!(buy_report.order_side, OrderSide::Buy);
        assert_eq!(sell_report.order_side, OrderSide::Sell);
        assert_ne!(buy_report, sell_report);
    }
}

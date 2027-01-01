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

//! Conservative, account-scoped futures order reservations.
//! The caller owns the book and financial projection exclusively; no broker or
//! native order dispatch is performed by these calculations.

use std::collections::{BTreeMap, HashSet};

use anyhow::Context;
use indexmap::IndexSet;
use nautilus_core::UnixNanos;
use rust_decimal::Decimal;

use super::{
    CashAuthority, ExactMoney, FinancialAction, FinancialEvent, FinancialProjection,
    FinancialReceipt, FinancialScope, MarginKind, PositionTreatment, QuantityUnit, QuoteConvention,
    Side, TermsBook, VariationFormula, arithmetic::quantity_add,
};
use crate::{identifiers::InstrumentId, types::Currency};

/// Explicit full-fill limit intent in native contract units.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuturesOrderIntent {
    pub id: String,
    pub position_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub formula: VariationFormula,
    pub side: Side,
    pub quantity: Decimal,
    pub limit: Decimal,
    pub fee_bound: ExactMoney,
    pub at: UnixNanos,
    pub expires_at: UnixNanos,
}

/// Stock (long-only), premium-option or margined-option limit order in native units.
/// Stock principal and fees are reserved in its settlement currency; derivatives remain RUB.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashOrderIntent {
    pub id: String,
    pub position_id: String,
    pub instrument: InstrumentId,
    pub terms_id: String,
    pub source_sha256: String,
    pub treatment: PositionTreatment,
    pub side: Side,
    pub quantity: Decimal,
    pub limit: Decimal,
    pub fee_bound: ExactMoney,
    pub at: UnixNanos,
    pub expires_at: UnixNanos,
}

/// Gross requirements; initial and maintenance are alternatives for the same
/// positions. Pending orders are conservatively funded independently.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FuturesCollateral {
    pub cash: ExactMoney,
    pub position_initial: ExactMoney,
    pub position_maintenance: ExactMoney,
    /// Discounted unreserved foreign wallet value, not spendable RUB.
    pub fx_margin_credit: ExactMoney,
    /// Part of gross order reserves eligible for the same collateral credit.
    pub eligible_order_margin: ExactMoney,
    pub order_reserve: ExactMoney,
    pub cash_order_reserve: ExactMoney,
    pub premium_reserve: ExactMoney,
    pub bond_order_reserve: ExactMoney,
    pub bond_settlement_reserve: ExactMoney,
    pub required: ExactMoney,
}

impl FuturesCollateral {
    /// Negative available cash indicates a deficit, not credit permission.
    ///
    /// # Errors
    /// Returns an error if currencies differ or the exact subtraction overflows.
    pub fn available(self) -> anyhow::Result<ExactMoney> {
        self.cash.checked_sub(self.required)
    }

    /// Noncancellable RUB settlement obligations plus uncovered maintenance.
    ///
    /// # Errors
    /// Returns an error if the reserves have incompatible currencies or their sum overflows.
    pub fn maintenance_required(self) -> anyhow::Result<ExactMoney> {
        let uncovered = ExactMoney {
            currency: self.cash.currency,
            amount_nanos: self
                .position_maintenance
                .amount_nanos
                .saturating_sub(self.fx_margin_credit.amount_nanos)
                .max(0),
        };
        uncovered
            .checked_add(self.premium_reserve)?
            .checked_add(self.bond_settlement_reserve)
    }

    // Compare signed maintenance surpluses without requiring the difference
    // of two representable balances to itself fit i128. For a nonnegative
    // requirement, subtraction can only underflow, never overflow above MAX.
    fn maintenance_gap_key(self) -> anyhow::Result<(bool, i128)> {
        let required = self.maintenance_required()?;
        anyhow::ensure!(
            required.currency == self.cash.currency && required.amount_nanos >= 0,
            "invalid maintenance requirement"
        );
        let (wrapped, underflow) = self
            .cash
            .amount_nanos
            .overflowing_sub(required.amount_nanos);
        // Underflowed values sort before representable ones. Within either
        // range, subtraction modulo 2^128 preserves ordering.
        Ok((!underflow, wrapped))
    }

    fn improves_maintenance_over(self, before: Self) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.cash.currency == before.cash.currency,
            "maintenance currency mismatch"
        );
        Ok(self.maintenance_gap_key()? > before.maintenance_gap_key()?)
    }

    /// Cash locks after applying the eligible FX credit to derivative margin
    /// only. Purchase principal, fees and settlement reserves remain in RUB.
    ///
    /// # Errors
    /// Returns an error if currencies differ or the exact reserve arithmetic overflows.
    pub fn native_cash_locks(self) -> anyhow::Result<(ExactMoney, ExactMoney)> {
        let reserves = self
            .cash_reserves()?
            .checked_sub(self.eligible_order_margin)?;
        let uncovered = |position: ExactMoney| -> anyhow::Result<ExactMoney> {
            let gross = position.checked_add(self.eligible_order_margin)?;
            let remaining = ExactMoney {
                currency: self.cash.currency,
                amount_nanos: gross
                    .amount_nanos
                    .saturating_sub(self.fx_margin_credit.amount_nanos)
                    .max(0),
            };
            remaining.checked_add(reserves)
        };
        Ok((
            uncovered(self.position_initial)?,
            uncovered(self.position_maintenance)?,
        ))
    }

    /// Total cash lock other than open derivative position margin.
    ///
    /// # Errors
    /// Returns an error if currencies differ or the exact reserve sum overflows.
    pub fn cash_reserves(self) -> anyhow::Result<ExactMoney> {
        self.order_reserve
            .checked_add(self.cash_order_reserve)?
            .checked_add(self.premium_reserve)?
            .checked_add(self.bond_order_reserve)?
            .checked_add(self.bond_settlement_reserve)
    }
}

/// Point-in-time FX collateral eligibility, independent of equity valuation.
/// The accepted fraction is 1 minus the broker haircut.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FxMarginMark {
    pub currency: Currency,
    pub source_sha256: String,
    pub observed_at: UnixNanos,
    pub available_at: UnixNanos,
    pub valid_until: UnixNanos,
    pub rub_per_unit: Decimal,
    pub accepted_fraction: Decimal,
}

impl FxMarginMark {
    /// Validate the publication interval and conservative discount.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid currency, publication timestamps,
    /// rates, haircuts, or source identifiers.
    pub fn validate(&self, rub: Currency) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.currency != rub
                && rub.code.as_str() == "RUB"
                && !self.observed_at.is_zero()
                && self.observed_at <= self.available_at
                && self.available_at < self.valid_until
                && self.rub_per_unit > Decimal::ZERO
                && self.accepted_fraction >= Decimal::ZERO
                && self.accepted_fraction <= Decimal::ONE
                && self.source_sha256.len() == 64
                && self
                    .source_sha256
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid FX collateral publication"
        );
        Ok(())
    }
}

/// Cash-based collateral classification. Between clearing boundaries this
/// is not a mark-to-market equity assessment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FuturesCashMarginStatus {
    Funded,
    InitialDeficit,
    MaintenanceDeficit,
    NegativeCash,
}

impl FuturesCollateral {
    #[must_use]
    pub fn cash_status(self) -> FuturesCashMarginStatus {
        if self.cash.amount_nanos < 0 {
            FuturesCashMarginStatus::NegativeCash
        } else if self.cash.amount_nanos
            < self
                .position_maintenance
                .amount_nanos
                .saturating_sub(self.fx_margin_credit.amount_nanos)
                .max(0)
                .saturating_add(self.premium_reserve.amount_nanos)
                .saturating_add(self.bond_settlement_reserve.amount_nanos)
        {
            FuturesCashMarginStatus::MaintenanceDeficit
        } else if self.cash.amount_nanos < self.required.amount_nanos {
            FuturesCashMarginStatus::InitialDeficit
        } else {
            FuturesCashMarginStatus::Funded
        }
    }
}

const RESERVATION_CHECKPOINT_VERSION: u32 = 1;
const MAX_RESERVATION_CHECKPOINT_BYTES: usize = 32 * 1024 * 1024;
const RECOVERY_MAGIC: &[u8; 8] = b"NAUTREC1";
const RECOVERY_HEADER_BYTES: usize = 24;
const MAX_RECOVERY_BYTES: usize = RECOVERY_HEADER_BYTES + 160 * 1024 * 1024;

#[derive(Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ReservationCheckpoint {
    version: u32,
    financial_digest: String,
    financial_revision: u64,
    scope: FinancialScope,
    currency: Currency,
    at: UnixNanos,
    mixed_cash: bool,
    open: BTreeMap<String, FuturesOrderIntent>,
    cash_open: BTreeMap<String, CashOrderIntent>,
    seen: Vec<String>,
    // Older checkpoints resolved same-clock ties by ID. Preserve their bytes
    // when the admission queue already agrees with that deterministic order.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    admission_order: Vec<String>,
    fx_margin_marks: BTreeMap<String, FxMarginMark>,
}

/// Trusted pointer to one immutable recovery package. The durable owner
/// must update this record with a transactional compare-and-swap.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RecoveryHead {
    generation: u64,
    revision: u64,
    at: UnixNanos,
    digest: String,
    scope: FinancialScope,
}

impl RecoveryHead {
    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }
    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }
    #[must_use]
    pub const fn at(&self) -> UnixNanos {
        self.at
    }
    #[must_use]
    pub fn digest(&self) -> &str {
        &self.digest
    }
    #[must_use]
    pub fn scope(&self) -> &FinancialScope {
        &self.scope
    }
}

/// In-memory reservation owner. Intents and cancellations are not journaled
/// by `FinancialProjection`. A separate durable owner must atomically persist
/// the financial archive and reservation checkpoint with trusted commitments.
#[derive(Clone, Debug)]
pub struct FuturesOrderReservations {
    scope: FinancialScope,
    currency: Currency,
    open: BTreeMap<String, FuturesOrderIntent>,
    cash_open: BTreeMap<String, CashOrderIntent>,
    seen: HashSet<String>,
    admission_order: IndexSet<String>,
    last_at: Option<UnixNanos>,
    mixed_cash: bool,
    fx_margin_marks: BTreeMap<String, FxMarginMark>,
}

// Keep collateral in exact nanounits and round down to the reporting
// currency's cash increment. The fallback covers the full i128 wallet range
// and two Decimal mantissas (at most 128 + 96 + 96 bits).
fn discounted_fx_nanos(
    balance: i128,
    rate: Decimal,
    accepted: Decimal,
    precision: u32,
) -> anyhow::Result<i128> {
    use ruint::aliases::U512;

    anyhow::ensure!(
        balance >= 0
            && rate > Decimal::ZERO
            && accepted >= Decimal::ZERO
            && accepted <= Decimal::ONE
            && precision <= 9,
        "invalid FX collateral factors"
    );
    let step = 10_i128.pow(9 - precision);

    if let Ok(units) = Decimal::try_from_i128_with_scale(balance, 9) {
        // Decimal construction can rescale; prove that the fast-path wallet
        // is exact before using it for a conservative collateral calculation.
        if super::arithmetic::scaled(&[units], &[], 9).is_ok_and(|n| n == balance)
            && let Ok(rounded) =
                super::arithmetic::scaled_floor_nonnegative(&[units, rate, accepted], precision)
        {
            return rounded.checked_mul(step).context("FX collateral overflow");
        }
    }

    let numerator = U512::from(balance.unsigned_abs())
        * U512::from(rate.mantissa().unsigned_abs())
        * U512::from(accepted.mantissa().unsigned_abs());
    let denominator = U512::from(10_u128.pow(rate.scale()))
        * U512::from(10_u128.pow(accepted.scale()))
        * U512::from(step.unsigned_abs());
    let result = (numerator / denominator) * U512::from(step.unsigned_abs());
    anyhow::ensure!(
        result <= U512::from(i128::MAX.unsigned_abs()),
        "FX collateral overflow"
    );
    Ok(i128::try_from(result.to::<u128>())?)
}

fn valid_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 480 && id.trim() == id && !id.chars().any(char::is_control)
}

fn signed(side: Side, quantity: Decimal) -> Decimal {
    match side {
        Side::Buy => quantity,
        Side::Sell => -quantity,
    }
}

impl FuturesOrderReservations {
    /// Creates an empty, isolated RUB backtest reservation book.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an invalid financial scope or a currency other
    /// than RUB.
    pub fn new(scope: FinancialScope, currency: Currency) -> anyhow::Result<Self> {
        anyhow::ensure!(
            scope.environment == "backtest"
                && valid_id(&scope.dataset)
                && valid_id(&scope.account)
                && currency.code.as_str() == "RUB",
            "invalid futures reservation scope"
        );
        Ok(Self {
            scope,
            currency,
            open: BTreeMap::new(),
            cash_open: BTreeMap::new(),
            seen: HashSet::new(),
            admission_order: IndexSet::new(),
            last_at: None,
            mixed_cash: false,
            fx_margin_marks: BTreeMap::new(),
        })
    }

    /// Opt in to a shared RUB cash ledger. All non-reserved admissions
    /// must go through `apply_mixed_event` on this same reservation owner.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an invalid financial scope or a currency other
    /// than RUB.
    pub fn new_mixed_cash(scope: FinancialScope, currency: Currency) -> anyhow::Result<Self> {
        let mut owner = Self::new(scope, currency)?;
        owner.mixed_cash = true;
        Ok(owner)
    }

    /// Returns the active reservation's relative admission rank for price-time ties.
    /// A successful replacement rejoins the queue. Partial fills retain priority.
    /// Ranks are local to the current snapshot and can change after removals.
    #[must_use]
    pub fn admission_rank(&self, id: &str) -> Option<usize> {
        self.admission_order.get_index_of(id)
    }

    fn admission_time(&self, id: &str) -> Option<UnixNanos> {
        self.open
            .get(id)
            .map(|o| o.at)
            .or_else(|| self.cash_open.get(id).map(|o| o.at))
    }

    fn legacy_priority(&self) -> bool {
        self.admission_order
            .iter()
            .map(|id| (self.admission_time(id), id))
            .is_sorted()
    }

    /// Capture reservations at a validated observation boundary.
    ///
    /// The returned bytes and digest must be persisted atomically with the
    /// financial archive. Retain the expected digest and clock independently
    /// of these bytes. This API does not provide durable storage itself.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent ledgers, expired orders and oversized
    /// checkpoints.
    pub fn capture_checkpoint(
        &self,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        self.collateral(projection, book, at)?;
        let financial = super::capture_financial_archive(projection, book)?;
        let mut seen: Vec<_> = self.seen.iter().cloned().collect();
        seen.sort_unstable();
        let checkpoint = ReservationCheckpoint {
            version: RESERVATION_CHECKPOINT_VERSION,
            financial_digest: financial.blake3,
            financial_revision: financial.revision,
            scope: self.scope.clone(),
            currency: self.currency,
            at,
            mixed_cash: self.mixed_cash,
            open: self.open.clone(),
            cash_open: self.cash_open.clone(),
            seen,
            admission_order: if self.legacy_priority() {
                Vec::new()
            } else {
                self.admission_order.iter().cloned().collect()
            },
            fx_margin_marks: self.fx_margin_marks.clone(),
        };
        let bytes = serde_json::to_vec(&checkpoint)?;
        anyhow::ensure!(
            bytes.len() <= MAX_RESERVATION_CHECKPOINT_BYTES,
            "reservation checkpoint too large"
        );
        let digest = blake3::hash(&bytes).to_hex().to_string();
        Ok((bytes, digest))
    }

    /// Restore a checkpoint against an already verified financial projection.
    ///
    /// The digest and clock must come from an independently trusted durable
    /// commitment; a digest obtained from untrusted checkpoint bytes is not
    /// authentication. Active orders, retired identities and FX publications
    /// are restored together. Cash and margin are recomputed, not trusted.
    ///
    /// # Errors
    /// Returns an error if it encounters corrupt, noncanonical, mismatched or inconsistent
    /// checkpoints.
    pub fn restore_checkpoint(
        bytes: &[u8],
        expected_digest: &str,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            bytes.len() <= MAX_RESERVATION_CHECKPOINT_BYTES
                && blake3::hash(bytes).to_hex().as_str() == expected_digest,
            "reservation checkpoint size or digest mismatch"
        );
        let checkpoint: ReservationCheckpoint = serde_json::from_slice(bytes)?;
        anyhow::ensure!(
            serde_json::to_vec(&checkpoint)? == bytes,
            "noncanonical reservation checkpoint"
        );
        let financial = super::capture_financial_archive(projection, book)?;
        anyhow::ensure!(
            checkpoint.version == RESERVATION_CHECKPOINT_VERSION
                && checkpoint.financial_digest == financial.blake3
                && checkpoint.financial_revision == financial.revision
                && &checkpoint.scope == projection.scope()
                && checkpoint.at == at,
            "reservation checkpoint financial identity or clock mismatch"
        );
        anyhow::ensure!(
            checkpoint
                .open
                .len()
                .saturating_add(checkpoint.cash_open.len())
                <= 4096
                && checkpoint.seen.iter().all(|id| valid_id(id))
                && checkpoint.seen.windows(2).all(|pair| pair[0] < pair[1]),
            "invalid reservation checkpoint identity set"
        );
        let mut owner = Self::new(checkpoint.scope, checkpoint.currency)?;
        owner.mixed_cash = checkpoint.mixed_cash;
        owner.last_at = Some(at);
        owner.seen = checkpoint.seen.into_iter().collect();
        let mut active_ids = HashSet::new();
        let mut positions = HashSet::new();

        for (key, id, position) in checkpoint
            .open
            .iter()
            .map(|(key, order)| (key, &order.id, &order.position_id))
            .chain(
                checkpoint
                    .cash_open
                    .iter()
                    .map(|(key, order)| (key, &order.id, &order.position_id)),
            )
        {
            anyhow::ensure!(
                key == id
                    && owner.seen.contains(id)
                    && active_ids.insert(id)
                    && valid_id(position)
                    && positions.insert(position),
                "duplicate or invalid active reservation identity"
            );
        }

        for (key, mark) in &checkpoint.fx_margin_marks {
            mark.validate(owner.currency)?;
            anyhow::ensure!(
                owner.mixed_cash
                    && key == mark.currency.code.as_str()
                    && mark.available_at <= at
                    && projection.balance(mark.currency).is_some(),
                "invalid restored FX collateral mark"
            );
        }
        owner.open = checkpoint.open;
        owner.cash_open = checkpoint.cash_open;
        owner.fx_margin_marks = checkpoint.fx_margin_marks;
        if checkpoint.admission_order.is_empty() {
            let mut ids: Vec<_> = owner.open.keys().chain(owner.cash_open.keys()).collect();
            ids.sort_unstable_by_key(|id| (owner.admission_time(id), *id));
            owner.admission_order = ids.into_iter().cloned().collect();
        } else {
            let count = checkpoint.admission_order.len();
            owner.admission_order = checkpoint.admission_order.into_iter().collect();
            anyhow::ensure!(
                count == owner.open.len() + owner.cash_open.len()
                    && owner.admission_order.len() == count
                    && owner
                        .admission_order
                        .iter()
                        .all(|id| owner.admission_time(id).is_some())
                    && owner
                        .admission_order
                        .iter()
                        .map(|id| owner.admission_time(id))
                        .is_sorted()
                    && !owner.legacy_priority(),
                "invalid or noncanonical reservation admission order"
            );
        }
        owner.collateral(projection, book, at)?;
        Ok(owner)
    }

    /// Capture one versioned binary recovery package containing the financial
    /// replay archive and its corresponding reservation checkpoint.
    ///
    /// The package is a single persistence unit. Its digest, expected scope,
    /// revision and clock must be committed by a trusted durable owner; this
    /// method performs no filesystem operations.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent state, expired orders and oversized
    /// packages.
    pub fn capture_recovery_package(
        &self,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<(Vec<u8>, String)> {
        let financial = super::capture_financial_archive(projection, book)?;
        let (reservations, _) = self.capture_checkpoint(projection, book, at)?;
        let size = RECOVERY_HEADER_BYTES
            .checked_add(financial.bytes.len())
            .and_then(|n| n.checked_add(reservations.len()))
            .context("recovery package size overflow")?;
        anyhow::ensure!(size <= MAX_RECOVERY_BYTES, "recovery package too large");
        let mut bytes = Vec::with_capacity(size);
        bytes.extend_from_slice(RECOVERY_MAGIC);
        bytes.extend_from_slice(&u64::try_from(financial.bytes.len())?.to_le_bytes());
        bytes.extend_from_slice(&u64::try_from(reservations.len())?.to_le_bytes());
        bytes.extend_from_slice(&financial.bytes);
        bytes.extend_from_slice(&reservations);
        let digest = blake3::hash(&bytes).to_hex().to_string();
        Ok((bytes, digest))
    }

    /// Verify the package commitment, replay the financial archive, then
    /// restore and revalidate reservations against that exact replay.
    ///
    /// No state is returned unless both components succeed. Expected inputs
    /// must come from an independent trusted checkpoint, not package contents.
    ///
    /// # Errors
    /// Returns an error if it encounters corrupt framing, unknown versions, trailing data, stale
    /// or mismatched commitments and invalid reconstructed state.
    pub fn restore_recovery_package(
        bytes: &[u8],
        expected_digest: &str,
        expected_scope: &FinancialScope,
        expected_revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<(FinancialProjection, TermsBook, Self)> {
        anyhow::ensure!(
            (RECOVERY_HEADER_BYTES..=MAX_RECOVERY_BYTES).contains(&bytes.len())
                && blake3::hash(bytes).to_hex().as_str() == expected_digest,
            "recovery package size or digest mismatch"
        );
        anyhow::ensure!(
            &bytes[..8] == RECOVERY_MAGIC,
            "unknown recovery package version"
        );
        let financial_len = usize::try_from(u64::from_le_bytes(bytes[8..16].try_into()?))?;
        let reservation_len = usize::try_from(u64::from_le_bytes(bytes[16..24].try_into()?))?;
        anyhow::ensure!(
            financial_len <= 128 * 1024 * 1024
                && reservation_len <= MAX_RESERVATION_CHECKPOINT_BYTES,
            "recovery component too large"
        );
        let boundary = RECOVERY_HEADER_BYTES
            .checked_add(financial_len)
            .context("financial recovery boundary overflow")?;
        anyhow::ensure!(
            boundary.checked_add(reservation_len) == Some(bytes.len()),
            "recovery package framing mismatch"
        );
        let financial = &bytes[RECOVERY_HEADER_BYTES..boundary];
        let reservations = &bytes[boundary..];
        let financial_digest = blake3::hash(financial).to_hex().to_string();
        let reservation_digest = blake3::hash(reservations).to_hex().to_string();
        let (projection, book) = super::restore_financial_archive(
            financial,
            &financial_digest,
            expected_scope,
            CashAuthority::Calculated,
            expected_revision,
        )?;
        let owner =
            Self::restore_checkpoint(reservations, &reservation_digest, &projection, &book, at)?;
        Ok((projection, book, owner))
    }

    /// Publish an immutable, content-addressed recovery package in an existing
    /// trusted local directory. Unix only: publication uses a same-directory
    /// hard link, followed by directory fsync. No existing package is replaced.
    ///
    /// The caller must commit the returned digest, revision and clock in its
    /// trusted checkpoint store AFTER success. Unreferenced packages are safe
    /// to garbage collect only when no reader or writer can still use them.
    /// A failed call may leave an unreferenced package, never a partial package
    /// at its final name. This is not a multi-writer latest-pointer protocol.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent state, filesystem failures or mismatched
    /// existing data.
    #[cfg(unix)]
    pub fn persist_recovery_package(
        &self,
        directory: &std::path::Path,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<String> {
        use std::{
            fs,
            io::Write,
            os::unix::fs::OpenOptionsExt,
            sync::atomic::{AtomicU64, Ordering},
        };
        static NONCE: AtomicU64 = AtomicU64::new(0);

        let (bytes, digest) = self.capture_recovery_package(projection, book, at)?;
        let dir = fs::File::open(directory)?;
        anyhow::ensure!(
            dir.metadata()?.is_dir(),
            "recovery destination is not a directory"
        );
        let target = directory.join(format!("{digest}.recovery"));
        // Exclusive creation avoids following an existing temporary symlink.
        let (temporary, mut file) = (0..128)
            .find_map(|_| {
                let nonce = NONCE.fetch_add(1, Ordering::Relaxed);
                let path = directory.join(format!(".recovery-{}-{nonce}.tmp", std::process::id()));
                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                {
                    Ok(file) => Some(Ok((path, file))),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(e) => Some(Err(e)),
                }
            })
            .context("temporary recovery filename exhausted")??;

        let published = (|| -> anyhow::Result<()> {
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);

            match fs::hard_link(&temporary, &target) {
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                    let existing = Self::read_recovery_bytes(directory, &digest)?;
                    anyhow::ensure!(existing == bytes, "existing recovery package differs");
                    fs::File::open(&target)?.sync_all()?;
                }
                Err(e) => return Err(e.into()),
            }
            dir.sync_all()?;
            Ok(())
        })();
        let cleanup = fs::remove_file(&temporary);
        published?;
        cleanup?;
        dir.sync_all()?;
        Ok(digest)
    }

    #[cfg(unix)]
    fn read_recovery_bytes(directory: &std::path::Path, digest: &str) -> anyhow::Result<Vec<u8>> {
        use std::io::Read;
        anyhow::ensure!(
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b)),
            "invalid recovery digest"
        );
        let path = directory.join(format!("{digest}.recovery"));
        anyhow::ensure!(
            std::fs::symlink_metadata(&path)?.file_type().is_file(),
            "recovery package must be a regular file"
        );
        let file = std::fs::File::open(path)?;
        anyhow::ensure!(
            file.metadata()?.len() <= u64::try_from(MAX_RECOVERY_BYTES)?,
            "recovery file too large"
        );
        let mut bytes = Vec::new();
        file.take(u64::try_from(MAX_RECOVERY_BYTES)? + 1)
            .read_to_end(&mut bytes)?;
        anyhow::ensure!(
            bytes.len() <= MAX_RECOVERY_BYTES && blake3::hash(&bytes).to_hex().as_str() == digest,
            "recovery file size or digest mismatch"
        );
        Ok(bytes)
    }

    /// Prepare a monotonic successor to a trusted recovery head. The package
    /// is durable before the candidate is returned. The caller must commit
    /// the candidate using compare-and-swap against the exact prior head.
    /// A failed compare-and-swap leaves only an unreferenced immutable package.
    ///
    /// # Errors
    /// Returns an error if it encounters regressing clocks or revisions, changed scope and
    /// divergent financial history. Does not publish a mutable latest pointer.
    #[cfg(unix)]
    pub fn prepare_recovery_head(
        &self,
        directory: &std::path::Path,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
        prior: Option<&RecoveryHead>,
    ) -> anyhow::Result<RecoveryHead> {
        let generation = if let Some(head) = prior {
            anyhow::ensure!(
                &head.scope == projection.scope()
                    && head.generation > 0
                    && head.revision <= projection.revision()
                    && head.at <= at,
                "regressing recovery head"
            );
            let (previous, previous_book, _) = Self::load_recovery_package(
                directory,
                &head.digest,
                &head.scope,
                head.revision,
                head.at,
            )?;
            let (_, _, opening, events) = projection.replay_parts();
            let (_, _, previous_opening, previous_events) = previous.replay_parts();
            anyhow::ensure!(
                opening == previous_opening && events.starts_with(&previous_events),
                "recovery history diverges from trusted head"
            );
            let versions = book.ordered_versions();
            anyhow::ensure!(
                previous_book
                    .ordered_versions()
                    .iter()
                    .all(|version| versions.iter().any(|candidate| candidate == version)),
                "recovery terms history diverges from trusted head"
            );
            head.generation
                .checked_add(1)
                .context("recovery generation overflow")?
        } else {
            1
        };
        let digest = self.persist_recovery_package(directory, projection, book, at)?;

        if let Some(head) = prior {
            // Exact retries do not consume a generation.
            if head.digest == digest {
                return Ok(head.clone());
            }
        }
        Ok(RecoveryHead {
            generation,
            revision: projection.revision(),
            at,
            digest,
            scope: projection.scope().clone(),
        })
    }

    /// Commit a recovery head under an exclusive advisory filesystem lock.
    ///
    /// All writers must use this protocol in the same trusted local directory,
    /// dedicated to one account scope. Never remove the lock file. The caller
    /// provides the exact expected head (None only for initialization).
    /// A failed directory sync after rename has an uncertain commit outcome:
    /// reread the head before retrying. External trusted generation floors
    /// remain necessary to detect rollback of the entire directory.
    ///
    /// # Errors
    /// Returns an error if it encounters stale writers, divergent history, malformed heads and
    /// I/O errors.
    #[cfg(unix)]
    pub fn commit_recovery_head(
        &self,
        directory: &std::path::Path,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
        expected: Option<&RecoveryHead>,
    ) -> anyhow::Result<RecoveryHead> {
        use std::{
            fs,
            io::Write,
            os::unix::fs::OpenOptionsExt,
            sync::atomic::{AtomicU64, Ordering},
        };
        static NONCE: AtomicU64 = AtomicU64::new(0);
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("recovery.lock"))?;
        lock.lock()?;
        let current = Self::read_recovery_head(directory)?;
        anyhow::ensure!(
            current.as_ref() == expected,
            "recovery head compare-and-swap conflict"
        );
        let candidate = self.prepare_recovery_head(directory, projection, book, at, expected)?;
        if current.as_ref() == Some(&candidate) {
            return Ok(candidate);
        }
        let bytes = serde_json::to_vec(&candidate)?;
        anyhow::ensure!(bytes.len() <= 4096, "recovery head too large");
        let (temporary, mut file) = (0..128)
            .find_map(|_| {
                let nonce = NONCE.fetch_add(1, Ordering::Relaxed);
                let path = directory.join(format!(".head-{}-{nonce}.tmp", std::process::id()));
                match fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(&path)
                {
                    Ok(file) => Some(Ok((path, file))),
                    Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => None,
                    Err(e) => Some(Err(e)),
                }
            })
            .context("temporary head filename exhausted")??;
        let result = (|| -> anyhow::Result<()> {
            file.write_all(&bytes)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, directory.join("recovery.head"))?;
            fs::File::open(directory)?.sync_all()?;
            Ok(())
        })();

        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result?;
        Ok(candidate)
    }

    /// Read the current local head. Atomic replacement prevents torn reads.
    /// This is not an independent anti-rollback commitment.
    ///
    /// # Errors
    /// Returns an error if it encounters malformed or oversized head records and filesystem
    /// errors.
    #[cfg(unix)]
    pub fn read_recovery_head(directory: &std::path::Path) -> anyhow::Result<Option<RecoveryHead>> {
        use std::{fs, io::Read};
        let path = directory.join("recovery.head");
        match fs::symlink_metadata(&path) {
            Ok(meta) => anyhow::ensure!(
                meta.file_type().is_file() && meta.len() <= 4096,
                "invalid recovery head file"
            ),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        }
        let mut bytes = Vec::new();
        fs::File::open(path)?.take(4097).read_to_end(&mut bytes)?;
        anyhow::ensure!(bytes.len() <= 4096, "recovery head too large");
        let head: RecoveryHead = serde_json::from_slice(&bytes)?;
        anyhow::ensure!(
            head.generation > 0
                && !head.at.is_zero()
                && head.digest.len() == 64
                && head
                    .digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                && serde_json::to_vec(&head)? == bytes,
            "invalid recovery head"
        );
        Ok(Some(head))
    }

    /// Remove explicitly selected, unreferenced immutable recovery packages.
    ///
    /// The caller must guarantee that no external trusted head, reader,
    /// backup or independently prepared candidate still references a removed
    /// package. All concurrent writers must use `commit_recovery_head`. This
    /// method never discovers deletion candidates automatically.
    ///
    /// # Errors
    /// Returns an error if it encounters stale heads, invalid digests, protected packages and I/O
    /// errors. A filesystem failure may leave a subset of the requested files removed.
    #[cfg(unix)]
    pub fn prune_recovery_packages(
        directory: &std::path::Path,
        expected: &RecoveryHead,
        candidates: &[String],
        protected: &[String],
    ) -> anyhow::Result<usize> {
        use std::{fs, os::unix::fs::OpenOptionsExt};
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .mode(0o600)
            .open(directory.join("recovery.lock"))?;
        lock.lock()?;
        anyhow::ensure!(
            Self::read_recovery_head(directory)?.as_ref() == Some(expected),
            "recovery prune compare-and-swap conflict"
        );
        // Verify that the retained head is recoverable before deleting anything.
        Self::load_recovery_head(directory, expected, expected.generation, &expected.scope)?;
        let valid_digest = |digest: &str| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        };
        anyhow::ensure!(
            protected.iter().all(|digest| valid_digest(digest)),
            "invalid protected recovery digest"
        );
        let protected: HashSet<_> = protected.iter().map(String::as_str).collect();
        let mut unique = HashSet::new();
        let mut paths = Vec::new();

        for digest in candidates {
            anyhow::ensure!(
                valid_digest(digest)
                    && digest != &expected.digest
                    && !protected.contains(digest.as_str())
                    && unique.insert(digest.as_str()),
                "invalid, duplicate or protected recovery deletion candidate"
            );
            let path = directory.join(format!("{digest}.recovery"));
            match fs::symlink_metadata(&path) {
                Ok(meta) => {
                    anyhow::ensure!(
                        meta.file_type().is_file(),
                        "recovery deletion candidate is not a regular file"
                    );
                    paths.push(path);
                }
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
        let dir = fs::File::open(directory)?;
        let mut removed = 0;

        for path in paths {
            if let Err(e) = fs::remove_file(path) {
                dir.sync_all()?;
                return Err(e.into());
            }
            removed += 1;
        }
        dir.sync_all()?;
        Ok(removed)
    }

    /// Restore the exact generation selected by a trusted durable owner.
    ///
    /// # Errors
    /// Returns an error if it encounters a stale generation or any invalid package.
    #[cfg(unix)]
    pub fn load_recovery_head(
        directory: &std::path::Path,
        head: &RecoveryHead,
        minimum_generation: u64,
        expected_scope: &FinancialScope,
    ) -> anyhow::Result<(FinancialProjection, TermsBook, Self)> {
        anyhow::ensure!(
            head.generation > 0
                && head.generation >= minimum_generation
                && &head.scope == expected_scope,
            "stale or foreign recovery head"
        );
        Self::load_recovery_package(
            directory,
            &head.digest,
            expected_scope,
            head.revision,
            head.at,
        )
    }

    /// Restore only the package named by an independently trusted digest.
    /// Never scan the directory to guess the latest financial state.
    ///
    /// # Errors
    /// Returns an error if it encounters missing, corrupt, stale or incompatible packages.
    #[cfg(unix)]
    pub fn load_recovery_package(
        directory: &std::path::Path,
        expected_digest: &str,
        expected_scope: &FinancialScope,
        expected_revision: u64,
        at: UnixNanos,
    ) -> anyhow::Result<(FinancialProjection, TermsBook, Self)> {
        let bytes = Self::read_recovery_bytes(directory, expected_digest)?;
        Self::restore_recovery_package(
            &bytes,
            expected_digest,
            expected_scope,
            expected_revision,
            at,
        )
    }

    pub(super) fn check(
        &self,
        projection: &FinancialProjection,
        at: UnixNanos,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            projection.scope() == &self.scope
                && projection.cash_authority() == CashAuthority::Calculated
                && if self.mixed_cash {
                    projection.is_mixed_cash_book(self.currency)
                } else {
                    projection.is_futures_delivery_book(self.currency)
                },
            "futures reservation scope or financial inventory mismatch"
        );
        anyhow::ensure!(
            !at.is_zero()
                && self.last_at.is_none_or(|last| last <= at)
                && projection.last_effective().is_none_or(|last| last <= at),
            "out-of-order futures reservation clock"
        );
        Ok(())
    }

    /// Apply a published eligibility mark to the dedicated mixed owner.
    /// No rate is inferred from trades or valuation marks.
    ///
    /// # Errors
    /// Returns an error if the operation encounters a missing wallet, invalid or regressing
    /// publication, or mismatched scope.
    pub fn set_fx_margin_mark(
        &mut self,
        projection: &FinancialProjection,
        mark: FxMarginMark,
        now: UnixNanos,
    ) -> anyhow::Result<()> {
        self.check(projection, now)?;
        mark.validate(self.currency)?;
        anyhow::ensure!(
            self.mixed_cash
                && mark.available_at == now
                && projection.balance(mark.currency).is_some(),
            "FX collateral requires a declared mixed wallet and publication clock"
        );
        let key = mark.currency.code.to_string();
        anyhow::ensure!(
            self.fx_margin_marks.get(&key).is_none_or(
                |prior| prior.available_at < now && prior.observed_at <= mark.observed_at
            ),
            "duplicate or regressing FX collateral publication"
        );
        self.fx_margin_marks.insert(key, mark);
        self.last_at = Some(now);
        Ok(())
    }

    fn fx_credit(
        &self,
        projection: &FinancialProjection,
        at: UnixNanos,
        foreign_reserves: &BTreeMap<String, ExactMoney>,
    ) -> anyhow::Result<ExactMoney> {
        let mut total = 0_i128;

        for mark in self.fx_margin_marks.values() {
            if at < mark.available_at || at >= mark.valid_until {
                continue;
            }
            let reserved = foreign_reserves
                .get(mark.currency.code.as_str())
                .map_or(0, |money| money.amount_nanos);
            let balance = projection
                .balance(mark.currency)
                .context("missing FX collateral wallet")?
                .checked_sub(reserved)
                .context("FX cash reserve overflow")?;
            anyhow::ensure!(balance >= 0, "negative free foreign collateral wallet");
            let precision = u32::from(self.currency.precision).min(9);
            let nanos = discounted_fx_nanos(
                balance,
                mark.rub_per_unit,
                mark.accepted_fraction,
                precision,
            )?;
            total = total
                .checked_add(nanos)
                .context("aggregate FX collateral overflow")?;
        }
        Ok(ExactMoney {
            currency: self.currency,
            amount_nanos: total,
        })
    }

    fn order_margin(
        &self,
        book: &TermsBook,
        order: &FuturesOrderIntent,
        at: UnixNanos,
    ) -> anyhow::Result<ExactMoney> {
        anyhow::ensure!(
            order.at <= at && at < order.expires_at,
            "expired or future futures reservation"
        );
        let terms = book.resolve(order.instrument, at, at)?;
        anyhow::ensure!(
            terms.id == order.terms_id
                && terms.source_sha256 == order.source_sha256
                && terms.money.currency == self.currency
                && matches!(terms.money.quotation, QuoteConvention::Points { .. }),
            "missing or changed futures order terms"
        );
        let money = terms.money;
        anyhow::ensure!(
            order.quantity > Decimal::ZERO
                && order
                    .quantity
                    .checked_rem(money.lot_size)
                    .is_some_and(|r| r.is_zero())
                && order.fee_bound.currency == self.currency
                && order.fee_bound.amount_nanos >= 0,
            "invalid futures quantity or fee ceiling"
        );
        money.consideration(order.limit, order.quantity, QuantityUnit::Native)?;
        let initial = money.margin(
            order.side,
            MarginKind::Initial,
            order.quantity,
            QuantityUnit::Native,
        )?;
        let maintenance = money.margin(
            order.side,
            MarginKind::Maintenance,
            order.quantity,
            QuantityUnit::Native,
        )?;
        ExactMoney {
            currency: self.currency,
            amount_nanos: initial.amount_nanos.max(maintenance.amount_nanos),
        }
        .checked_add(order.fee_bound)
    }

    /// Exact foreign cash locks by currency, excluding derivative collateral.
    /// Uses the same dated economics as order admission and collateral.
    ///
    /// # Errors
    /// Returns an error if it encounters invalid terms, clocks or unfunded foreign reservations.
    pub fn foreign_cash_reserves(
        &self,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<BTreeMap<String, ExactMoney>> {
        self.check(projection, at)?;
        let mut reserves = BTreeMap::<String, ExactMoney>::new();

        for order in self
            .cash_open
            .values()
            .filter(|order| order.fee_bound.currency != self.currency)
        {
            let reserve = self.cash_order_margin(projection, book, order, at)?;
            let total = reserves
                .entry(reserve.currency.code.to_string())
                .or_insert(ExactMoney {
                    currency: reserve.currency,
                    amount_nanos: 0,
                });
            *total = total.checked_add(reserve)?;
        }

        for reserve in reserves.values() {
            anyhow::ensure!(
                projection
                    .balance(reserve.currency)
                    .is_some_and(|balance| balance >= reserve.amount_nanos),
                "insufficient foreign cash order collateral"
            );
        }
        Ok(reserves)
    }

    /// Recompute gross collateral at the current clock; stale orders must
    /// be canceled or explicitly expired before another order can be admitted.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid terms, stale reservations, scope
    /// mismatches, or unrepresentable amounts.
    pub fn collateral(
        &self,
        projection: &FinancialProjection,
        book: &TermsBook,
        at: UnixNanos,
    ) -> anyhow::Result<FuturesCollateral> {
        self.check(projection, at)?;
        let zero = ExactMoney {
            currency: self.currency,
            amount_nanos: 0,
        };
        let mut initial = zero;
        let mut maintenance = zero;

        for (_, p) in projection.positions().filter(|(_, p)| {
            !p.quantity().is_zero()
                && (matches!(
                    p.treatment(),
                    PositionTreatment::Futures(_) | PositionTreatment::MarginedOption(_)
                ) || (p.treatment() == PositionTreatment::PremiumOption
                    && p.quantity() < Decimal::ZERO))
        }) {
            let terms = book.resolve(p.instrument(), at, at)?;
            anyhow::ensure!(
                terms.money.currency == self.currency
                    && (matches!(terms.money.quotation, QuoteConvention::Points { .. })
                        || (p.treatment() == PositionTreatment::PremiumOption
                            && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit))),
                "invalid dated derivative position terms"
            );
            let side = if p.quantity() > Decimal::ZERO {
                Side::Buy
            } else {
                Side::Sell
            };
            initial = initial.checked_add(terms.money.margin(
                side,
                MarginKind::Initial,
                p.quantity().abs(),
                QuantityUnit::Native,
            )?)?;
            maintenance = maintenance.checked_add(terms.money.margin(
                side,
                MarginKind::Maintenance,
                p.quantity().abs(),
                QuantityUnit::Native,
            )?)?;
        }
        let mut order_reserve = zero;
        let mut eligible_order_margin = zero;

        for order in self.open.values() {
            let reserve = self.order_margin(book, order, at)?;
            order_reserve = order_reserve.checked_add(reserve)?;
            eligible_order_margin =
                eligible_order_margin.checked_add(reserve.checked_sub(order.fee_bound)?)?;
        }
        let mut cash_order_reserve = zero;
        let foreign_reserves = self.foreign_cash_reserves(projection, book, at)?;
        for order in self
            .cash_open
            .values()
            .filter(|order| order.fee_bound.currency == self.currency)
        {
            let reserve = self.cash_order_margin(projection, book, order, at)?;
            cash_order_reserve = cash_order_reserve.checked_add(reserve)?;

            if matches!(order.treatment, PositionTreatment::MarginedOption(_))
                || order.treatment == PositionTreatment::PremiumOption && order.side == Side::Sell
            {
                eligible_order_margin =
                    eligible_order_margin.checked_add(reserve.checked_sub(order.fee_bound)?)?;
            }
        }
        let premium_reserve = ExactMoney {
            currency: self.currency,
            amount_nanos: projection.reserved_premium_cash(self.currency)?,
        };
        let bond_order_reserve = ExactMoney {
            currency: self.currency,
            amount_nanos: projection.reserved_bond_order_cash(self.currency)?,
        };
        let bond_settlement_reserve = ExactMoney {
            currency: self.currency,
            amount_nanos: projection.reserved_bond_cash(self.currency)?,
        };
        let cash = ExactMoney {
            currency: self.currency,
            amount_nanos: projection
                .balance(self.currency)
                .context("missing futures cash")?,
        };
        let mut collateral = FuturesCollateral {
            cash,
            position_initial: initial,
            position_maintenance: maintenance,
            fx_margin_credit: self.fx_credit(projection, at, &foreign_reserves)?,
            eligible_order_margin,
            order_reserve,
            cash_order_reserve,
            premium_reserve,
            bond_order_reserve,
            bond_settlement_reserve,
            required: zero,
        };
        let (initial_lock, maintenance_lock) = collateral.native_cash_locks()?;
        collateral.required = if initial_lock.amount_nanos >= maintenance_lock.amount_nanos {
            initial_lock
        } else {
            maintenance_lock
        };
        Ok(collateral)
    }

    /// Stage a cash-security, option or cash event on the shared ledger.
    /// Futures fills and clearing must use their dedicated admission paths.
    ///
    /// # Errors
    /// Returns an error if the operation encounters unsupported actions, mismatched clocks or
    /// terms, or an unfunded transition.
    pub fn apply_mixed_event(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<FinancialReceipt> {
        anyhow::ensure!(self.mixed_cash, "mixed cash admission not enabled");
        self.check(projection, now)?;
        anyhow::ensure!(
            event.effective_at == now && event.available_at == now,
            "mixed cash event clock mismatch"
        );
        let recovery = match &event.action {
            FinancialAction::Fill {
                position_id,
                instrument,
                treatment,
                commission,
                ..
            } => {
                let terms = book.resolve(*instrument, now, now)?;
                anyhow::ensure!(
                    terms.money.currency == self.currency
                        || (*treatment == PositionTreatment::Spot
                            && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                            && commission.currency == terms.money.currency
                            && commission.amount_nanos >= 0
                            && projection.balance(terms.money.currency).is_some()),
                    "foreign settlement requires funded long-only spot and local commission"
                );
                anyhow::ensure!(
                    !matches!(treatment, PositionTreatment::Futures(_))
                        && !self.open.values().any(|o| &o.position_id == position_id)
                        && !self
                            .cash_open
                            .values()
                            .any(|o| &o.position_id == position_id),
                    "reserved futures execution requires dedicated owner"
                );
                false
            }
            FinancialAction::DeferredOptionFill(f) => {
                anyhow::ensure!(
                    !self.open.values().any(|o| o.position_id == f.position_id)
                        && !self
                            .cash_open
                            .values()
                            .any(|o| o.position_id == f.position_id),
                    "option conflicts with active futures order"
                );
                false
            }
            FinancialAction::BondIndexation { instrument, .. } => {
                anyhow::ensure!(
                    !self
                        .open
                        .values()
                        .any(|order| order.instrument == *instrument)
                        && !self
                            .cash_open
                            .values()
                            .any(|order| order.instrument == *instrument),
                    "cancel instrument orders before bond indexation"
                );
                true
            }
            FinancialAction::ReserveBondBuyback { instrument, .. } => {
                anyhow::ensure!(
                    !self.open.values().any(|o| o.instrument == *instrument)
                        && !self.cash_open.values().any(|o| o.instrument == *instrument),
                    "cancel conflicting orders before issuer acceptance"
                );
                true
            }
            FinancialAction::BondBuyback {
                instrument,
                paid,
                commission,
                ..
            } => {
                anyhow::ensure!(
                    paid.currency == self.currency
                        && commission.currency == self.currency
                        && paid.amount_nanos > 0
                        && commission.amount_nanos >= 0
                        && commission.amount_nanos <= paid.amount_nanos
                        && !self
                            .open
                            .values()
                            .any(|order| order.instrument == *instrument)
                        && !self
                            .cash_open
                            .values()
                            .any(|order| order.instrument == *instrument),
                    "mixed buyback requires nonnegative cash and canceled instrument orders"
                );
                true
            }
            FinancialAction::Principal {
                instrument, paid, ..
            }
            | FinancialAction::DeferredPrincipal {
                instrument,
                amount: paid,
                ..
            } => {
                anyhow::ensure!(
                    paid.currency == self.currency
                        && paid.amount_nanos >= 0
                        && !self
                            .open
                            .values()
                            .any(|order| order.instrument == *instrument)
                        && !self
                            .cash_open
                            .values()
                            .any(|order| order.instrument == *instrument)
                        && !projection
                            .reserved_bond_orders()
                            .any(|(_, order)| order.limit.instrument == *instrument)
                        && !projection
                            .pending_bond_fills()
                            .any(|fill| fill.quote.instrument == *instrument),
                    "mixed principal requires settled title and canceled instrument orders"
                );
                true
            }
            FinancialAction::ResolveCorporateCompensation {
                paid, written_off, ..
            } => {
                anyhow::ensure!(
                    paid.amount_nanos >= 0
                        && written_off.amount_nanos >= 0
                        && paid.currency == written_off.currency
                        && projection.balance(paid.currency).is_some(),
                    "corporate resolution requires a declared cash wallet"
                );
                true
            }
            FinancialAction::PayCorporateCompensation { paid, .. } => {
                anyhow::ensure!(
                    paid.amount_nanos > 0 && projection.balance(paid.currency).is_some(),
                    "corporate receipt requires a declared cash wallet"
                );
                true
            }
            FinancialAction::SecurityExchange { source, target, .. } => {
                anyhow::ensure!(
                    !self
                        .open
                        .values()
                        .any(|o| o.instrument == *source || o.instrument == *target)
                        && !self
                            .cash_open
                            .values()
                            .any(|o| o.instrument == *source || o.instrument == *target),
                    "cancel source and successor orders before security exchange"
                );
                true
            }
            FinancialAction::StockSplit { instrument, .. } => {
                anyhow::ensure!(
                    !self
                        .open
                        .values()
                        .any(|order| order.instrument == *instrument)
                        && !self
                            .cash_open
                            .values()
                            .any(|order| order.instrument == *instrument),
                    "cancel instrument orders before stock split"
                );
                true
            }
            FinancialAction::FlipFill { .. }
            | FinancialAction::Clearing { .. }
            | FinancialAction::PerpetualClearing { .. }
            | FinancialAction::SettleDerivative(_) => {
                anyhow::bail!("mixed event requires dedicated derivative transition")
            }
            FinancialAction::CancelBondOrder { .. }
            | FinancialAction::ExpireBondOrder { .. }
            | FinancialAction::PayPremium { .. } => true,
            FinancialAction::FxConversion { foreign, .. } => foreign.amount_nanos < 0,
            FinancialAction::ExternalCash { money, .. } => money.amount_nanos > 0,
            _ => false,
        };
        // Nondebit corporate rights are not new trading exposure.
        let dividend_claim = match &event.action {
            FinancialAction::DetachRight(right) => Some(right.claim_id.clone()),
            FinancialAction::PayRight(payment) => Some(payment.claim_id.clone()),
            _ => None,
        };
        let mut staged = projection.clone();
        let receipt = staged.apply(book, event)?;
        let collateral = self.collateral(&staged, book, now)?;
        let dividend_recovery = if let Some(id) = dividend_claim {
            let claim = staged.claim(&id).context("missing staged dividend")?;
            claim.quantity() >= Decimal::ZERO
                && claim.funding().iter().all(|money| money.amount_nanos == 0)
                && receipt
                    .calculated_effects
                    .iter()
                    .all(|money| money.amount_nanos >= 0)
        } else {
            false
        };
        anyhow::ensure!(
            recovery || dividend_recovery || collateral.available()?.amount_nanos >= 0,
            "insufficient shared cash collateral"
        );
        *projection = staged;
        self.last_at = Some(now);
        Ok(receipt)
    }

    /// Settle an authenticated derivative terminal instruction on the mixed
    /// ledger. Outstanding orders cannot survive on either affected cycle.
    /// Cash-only mandatory obligations may reveal a deficit; physical delivery
    /// must remain fully funded and cannot create short stock or negative foreign cash.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent scope, clocks, active reservations,
    /// delivery or collateral.
    pub fn settle_mixed_derivative(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<FinancialReceipt> {
        anyhow::ensure!(self.mixed_cash, "mixed terminal settlement not enabled");
        self.check(projection, now)?;
        anyhow::ensure!(
            event.effective_at == now && event.available_at == now,
            "mixed terminal event clock mismatch"
        );
        let FinancialAction::SettleDerivative(instruction) = &event.action else {
            anyhow::bail!("expected mixed derivative terminal instruction");
        };
        let delivery_position = match instruction.delivery.as_ref().map(|d| &d.target) {
            Some(super::DeliveryTarget::Position {
                position_id,
                instrument,
                ..
            }) => {
                anyhow::ensure!(
                    *instrument != instruction.instrument,
                    "self delivery unsupported"
                );
                Some(position_id.as_str())
            }
            Some(super::DeliveryTarget::Currency { currency }) => {
                anyhow::ensure!(
                    *currency != self.currency && projection.balance(*currency).is_some(),
                    "mixed currency delivery requires a declared foreign wallet"
                );
                None
            }
            None => None,
        };
        let conflicts = |position: &str, instrument: InstrumentId| {
            instrument == instruction.instrument || delivery_position == Some(position)
        };
        anyhow::ensure!(
            !self
                .open
                .values()
                .any(|o| conflicts(&o.position_id, o.instrument))
                && !self
                    .cash_open
                    .values()
                    .any(|o| conflicts(&o.position_id, o.instrument)),
            "cancel affected orders before mixed terminal settlement"
        );
        let physical = instruction.delivery.is_some();
        let mut staged = projection.clone();
        let receipt = staged.apply(book, event)?;
        anyhow::ensure!(
            receipt.revision > projection.revision(),
            "duplicate mixed terminal transition"
        );
        let collateral = self.collateral(&staged, book, now)?;
        anyhow::ensure!(
            !physical || collateral.available()?.amount_nanos >= 0,
            "insufficient shared collateral after physical delivery"
        );
        *projection = staged;
        self.last_at = Some(now);
        Ok(receipt)
    }

    /// Reserve full directional collateral and the maximum fee, without
    /// assuming netting credits or anticipated PnL. Failure is atomic.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid or repeated order identities,
    /// incompatible positions, and insufficient collateral.
    pub fn reserve(
        &mut self,
        projection: &FinancialProjection,
        book: &TermsBook,
        order: FuturesOrderIntent,
        now: UnixNanos,
    ) -> anyhow::Result<FuturesCollateral> {
        self.check(projection, now)?;
        anyhow::ensure!(
            order.at == now
                && valid_id(&order.id)
                && valid_id(&order.position_id)
                && !self.seen.contains(&order.id)
                && self.open.len() + self.cash_open.len() < 4096
                && !self
                    .open
                    .values()
                    .any(|o| o.position_id == order.position_id)
                && !self
                    .cash_open
                    .values()
                    .any(|o| o.position_id == order.position_id),
            "invalid, duplicate or concurrent futures order identity"
        );
        self.order_margin(book, &order, now)?;
        if let Some(position) = projection.position(&order.position_id) {
            anyhow::ensure!(
                position.instrument() == order.instrument
                    && position.treatment() == PositionTreatment::Futures(order.formula)
                    && !position.quantity().is_zero(),
                "invalid futures position cycle"
            );
            let next = quantity_add(position.quantity(), signed(order.side, order.quantity))
                .context("futures order quantity not exactly representable")?;
            anyhow::ensure!(
                next.is_zero() || next.is_sign_negative() == position.quantity().is_sign_negative(),
                "futures position flip requires explicit split"
            );
        }
        let mut staged = self.clone();
        staged.seen.insert(order.id.clone());
        staged.admission_order.insert(order.id.clone());
        staged.open.insert(order.id.clone(), order);
        staged.last_at = Some(now);
        let collateral = staged.collateral(projection, book, now)?;
        anyhow::ensure!(
            collateral.available()?.amount_nanos >= 0,
            "insufficient futures order collateral"
        );
        *self = staged;
        Ok(collateral)
    }

    fn cash_order_margin(
        &self,
        projection: &FinancialProjection,
        book: &TermsBook,
        order: &CashOrderIntent,
        at: UnixNanos,
    ) -> anyhow::Result<ExactMoney> {
        anyhow::ensure!(
            self.mixed_cash
                && order.at <= at
                && at < order.expires_at
                && matches!(
                    order.treatment,
                    PositionTreatment::Spot
                        | PositionTreatment::PremiumOption
                        | PositionTreatment::MarginedOption(_)
                ),
            "invalid cash order treatment or clock"
        );
        let terms = book.resolve(order.instrument, at, at)?;
        let money = terms.money;
        anyhow::ensure!(
            terms.id == order.terms_id
                && terms.source_sha256 == order.source_sha256
                && (money.currency == self.currency
                    || (order.treatment == PositionTreatment::Spot
                        && projection.balance(money.currency).is_some()))
                && match order.treatment {
                    PositionTreatment::Spot =>
                        matches!(money.quotation, QuoteConvention::CurrencyPerUnit),
                    PositionTreatment::PremiumOption => matches!(
                        money.quotation,
                        QuoteConvention::CurrencyPerUnit | QuoteConvention::Points { .. }
                    ),
                    PositionTreatment::MarginedOption(_) =>
                        matches!(money.quotation, QuoteConvention::Points { .. }),
                    _ => false,
                }
                && order.quantity > Decimal::ZERO
                && order.limit > Decimal::ZERO
                && order.fee_bound.currency == money.currency
                && order.fee_bound.amount_nanos >= 0
                && order
                    .quantity
                    .checked_rem(money.lot_size)
                    .is_some_and(|r| r.is_zero()),
            "invalid dated cash order economics"
        );
        let value = money.consideration(order.limit, order.quantity, QuantityUnit::Native)?;
        let title = if let Some(position) = projection.position(&order.position_id) {
            anyhow::ensure!(
                position.instrument() == order.instrument
                    && position.treatment() == order.treatment
                    && position.currency() == money.currency
                    && !position.quantity().is_zero(),
                "invalid retained cash position cycle"
            );
            position.quantity()
        } else {
            Decimal::ZERO
        };
        let final_qty = quantity_add(title, signed(order.side, order.quantity))
            .context("cash order quantity not exactly representable")?;
        anyhow::ensure!(
            title.is_zero()
                || final_qty.is_zero()
                || title.is_sign_negative() == final_qty.is_sign_negative(),
            "cash order position flip requires explicit split"
        );
        anyhow::ensure!(
            order.treatment != PositionTreatment::Spot || final_qty >= Decimal::ZERO,
            "insufficient settled long title"
        );
        anyhow::ensure!(
            !projection
                .reserved_bond_orders()
                .any(|(_, o)| o.position_id == order.position_id)
                && !projection
                    .pending_bond_fills()
                    .any(|o| o.position_id == order.position_id),
            "cash order conflicts with reserved bond position"
        );
        // No prospective premium receipts, margin releases or trading gains
        // fund an order. Reserve only the new short exposure for a premium
        // option, and gross directional margin for a margined option.
        let margin_quantity = match order.treatment {
            PositionTreatment::PremiumOption
                if order.side == Side::Sell && title <= Decimal::ZERO =>
            {
                order.quantity
            }
            PositionTreatment::MarginedOption(_) => order.quantity,
            _ => Decimal::ZERO,
        };
        let mut reserve = order.fee_bound;

        if !margin_quantity.is_zero() {
            let initial = money.margin(
                order.side,
                MarginKind::Initial,
                margin_quantity,
                QuantityUnit::Native,
            )?;
            let maintenance = money.margin(
                order.side,
                MarginKind::Maintenance,
                margin_quantity,
                QuantityUnit::Native,
            )?;
            reserve = reserve.checked_add(ExactMoney {
                currency: self.currency,
                amount_nanos: initial.amount_nanos.max(maintenance.amount_nanos),
            })?;
        }

        if order.side == Side::Buy
            && !matches!(order.treatment, PositionTreatment::MarginedOption(_))
        {
            reserve = reserve.checked_add(value)?;
        }
        Ok(reserve)
    }

    /// Reserve purchase cash, fees, settled sale title or derivative margin.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent order identity, title, terms, clock or
    /// shared collateral.
    pub fn reserve_cash(
        &mut self,
        projection: &FinancialProjection,
        book: &TermsBook,
        order: CashOrderIntent,
        now: UnixNanos,
    ) -> anyhow::Result<FuturesCollateral> {
        self.check(projection, now)?;
        anyhow::ensure!(
            order.at == now
                && valid_id(&order.id)
                && valid_id(&order.position_id)
                && !self.seen.contains(&order.id)
                && self.open.len() + self.cash_open.len() < 4096
                && !self
                    .open
                    .values()
                    .any(|o| o.position_id == order.position_id)
                && !self
                    .cash_open
                    .values()
                    .any(|o| o.position_id == order.position_id),
            "invalid or concurrent cash order identity"
        );
        self.cash_order_margin(projection, book, &order, now)?;
        let mut staged = self.clone();
        staged.seen.insert(order.id.clone());
        staged.admission_order.insert(order.id.clone());
        staged.cash_open.insert(order.id.clone(), order);
        staged.last_at = Some(now);
        let collateral = staged.collateral(projection, book, now)?;
        anyhow::ensure!(
            collateral.available()?.amount_nanos >= 0,
            "insufficient shared cash order collateral"
        );
        *self = staged;
        Ok(collateral)
    }

    #[must_use]
    pub fn cash_order(&self, id: &str) -> Option<&CashOrderIntent> {
        self.cash_open.get(id)
    }

    /// Active cash intents in stable identity order.
    pub fn cash_orders(&self) -> impl Iterator<Item = &CashOrderIntent> {
        self.cash_open.values()
    }

    /// Execute reserved cash order with an actual fee, including full-cash deferred option premiums.
    ///
    /// # Errors
    /// Returns an error if it encounters mismatched evidence, duplicate executions or
    /// insufficient collateral.
    pub fn execute_cash_order(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        id: &str,
        event: FinancialEvent,
        now: UnixNanos,
        partial: bool,
    ) -> anyhow::Result<FinancialReceipt> {
        self.check(projection, now)?;
        let order = self.cash_open.get(id).context("unknown cash order")?;
        self.cash_order_margin(projection, book, order, now)?;
        let (position_id, instrument, terms_id, treatment, delta, price, commission) =
            match &event.action {
                FinancialAction::Fill {
                    position_id,
                    instrument,
                    terms_id,
                    treatment,
                    delta,
                    price,
                    accrued_per_bond: None,
                    commission,
                    ..
                } => (
                    position_id,
                    *instrument,
                    terms_id,
                    *treatment,
                    *delta,
                    *price,
                    *commission,
                ),
                FinancialAction::DeferredOptionFill(f)
                    if f.funding == super::PremiumFunding::FullCash =>
                {
                    (
                        &f.position_id,
                        f.instrument,
                        &f.terms_id,
                        PositionTreatment::PremiumOption,
                        f.delta,
                        f.price,
                        f.commission,
                    )
                }
                _ => anyhow::bail!("cash order requires supported execution evidence"),
            };
        let qty = delta.abs();
        let terms = book.resolve(order.instrument, now, now)?;
        anyhow::ensure!(
            event.effective_at == now
                && event.available_at == now
                && position_id == &order.position_id
                && instrument == order.instrument
                && terms_id == &order.terms_id
                && treatment == order.treatment
                && qty > Decimal::ZERO
                && qty
                    .checked_rem(terms.money.lot_size)
                    .is_some_and(|r| r.is_zero())
                && (if partial {
                    qty < order.quantity
                } else {
                    qty == order.quantity
                })
                && delta == signed(order.side, qty)
                && price > Decimal::ZERO
                && (if order.side == Side::Buy {
                    price <= order.limit
                } else {
                    price >= order.limit
                })
                && commission.currency == order.fee_bound.currency
                && commission.amount_nanos >= 0
                && commission.amount_nanos <= order.fee_bound.amount_nanos,
            "cash execution differs from reservation"
        );
        let mut staged_projection = projection.clone();
        let receipt = staged_projection.apply(book, event)?;
        anyhow::ensure!(
            receipt.revision > projection.revision(),
            "duplicate cash order execution"
        );
        let mut staged = self.clone();
        if partial {
            let remainder = staged
                .cash_open
                .get_mut(id)
                .context("missing staged cash reservation")?;
            remainder.quantity = quantity_add(remainder.quantity, -qty)
                .context("cash order remainder not exactly representable")?;
            remainder.fee_bound = remainder.fee_bound.checked_sub(commission)?;
        } else {
            staged.cash_open.remove(id);
            staged.admission_order.shift_remove(id);
        }
        staged.last_at = Some(now);
        anyhow::ensure!(
            staged
                .collateral(&staged_projection, book, now)?
                .available()?
                .amount_nanos
                >= 0,
            "insufficient shared collateral after cash order execution"
        );
        *projection = staged_projection;
        *self = staged;
        Ok(receipt)
    }

    /// Atomically replace an active limit reservation at the new priority time.
    /// The caller verifies the native order and supplies the full remaining size.
    ///
    /// # Errors
    /// Returns an error if ownership, expiry or treatment changes, the old order
    /// is absent, or the new reservation fails the normal collateral checks.
    pub fn replace_limit(
        &mut self,
        projection: &FinancialProjection,
        book: &TermsBook,
        order: FuturesOrderIntent,
        treatment: PositionTreatment,
        now: UnixNanos,
    ) -> anyhow::Result<FuturesCollateral> {
        self.check(projection, now)?;
        let mut staged = self.clone();
        let id = &order.id;
        // Only this private copy may reuse the ID, and only for the active
        // reservation being replaced. Failure leaves the old lock intact.
        anyhow::ensure!(staged.seen.remove(id), "unknown replacement order");
        staged.admission_order.shift_remove(id);
        let collateral = if let PositionTreatment::Futures(formula) = treatment {
            let old = staged
                .open
                .remove(id)
                .context("missing futures reservation")?;
            anyhow::ensure!(
                old.position_id == order.position_id
                    && old.instrument == order.instrument
                    && old.side == order.side
                    && old.expires_at == order.expires_at
                    && old.formula == formula
                    && order.formula == formula
                    && (old.limit != order.limit || old.quantity != order.quantity),
                "invalid futures replacement"
            );
            staged.reserve(projection, book, order, now)?
        } else {
            let old = staged
                .cash_open
                .remove(id)
                .context("missing cash reservation")?;
            anyhow::ensure!(
                old.position_id == order.position_id
                    && old.instrument == order.instrument
                    && old.side == order.side
                    && old.expires_at == order.expires_at
                    && old.treatment == treatment
                    && (old.limit != order.limit || old.quantity != order.quantity),
                "invalid cash replacement"
            );
            staged.reserve_cash(
                projection,
                book,
                CashOrderIntent {
                    id: order.id,
                    position_id: order.position_id,
                    instrument: order.instrument,
                    terms_id: order.terms_id,
                    source_sha256: order.source_sha256,
                    treatment,
                    side: order.side,
                    quantity: order.quantity,
                    limit: order.limit,
                    fee_bound: order.fee_bound,
                    at: order.at,
                    expires_at: order.expires_at,
                },
                now,
            )?
        };
        *self = staged;
        Ok(collateral)
    }

    /// Cancel an unexecuted order. Identity remains retired.
    ///
    /// # Errors
    /// Returns an error if the operation encounters an unknown reservation or a regressing
    /// financial clock.
    pub fn cancel(&mut self, id: &str, now: UnixNanos) -> anyhow::Result<()> {
        anyhow::ensure!(
            !now.is_zero() && self.last_at.is_none_or(|last| last <= now),
            "out-of-order futures cancellation"
        );
        anyhow::ensure!(
            self.open.remove(id).is_some() || self.cash_open.remove(id).is_some(),
            "unknown order reservation"
        );
        self.admission_order.shift_remove(id);
        self.last_at = Some(now);
        Ok(())
    }

    /// Active intents in immutable identity order. The matching owner applies
    /// its own deterministic price and time priority.
    pub fn orders(&self) -> impl Iterator<Item = &FuturesOrderIntent> {
        self.open.values()
    }

    /// Retained order intent for a matching preflight.
    #[must_use]
    pub fn order(&self, id: &str) -> Option<&FuturesOrderIntent> {
        self.open.get(id)
    }

    /// Earliest active order expiration, for native simulation timers.
    #[must_use]
    pub fn next_expiry(&self) -> Option<UnixNanos> {
        self.open
            .values()
            .map(|order| order.expires_at)
            .chain(self.cash_open.values().map(|order| order.expires_at))
            .min()
    }

    /// Release every expired reservation in stable identity order.
    ///
    /// # Errors
    /// Returns an error if the operation encounters a missing or regressing financial clock.
    pub fn expire(&mut self, now: UnixNanos) -> anyhow::Result<Vec<String>> {
        anyhow::ensure!(
            !now.is_zero() && self.last_at.is_none_or(|last| last <= now),
            "out-of-order futures expiration"
        );
        let mut ids: Vec<_> = self
            .open
            .iter()
            .filter(|(_, o)| o.expires_at <= now)
            .map(|(id, _)| id.clone())
            .chain(
                self.cash_open
                    .iter()
                    .filter(|(_, o)| o.expires_at <= now)
                    .map(|(id, _)| id.clone()),
            )
            .collect();
        ids.sort_unstable();
        for id in &ids {
            self.open.remove(id);
            self.cash_open.remove(id);
        }

        if !ids.is_empty() {
            self.admission_order
                .retain(|id| self.open.contains_key(id) || self.cash_open.contains_key(id));
        }
        self.last_at = Some(now);
        Ok(ids)
    }

    /// Apply a sourced forced reduction on an underfunded cash account.
    /// All active orders must be canceled first. No additional reserve is
    /// required to close risk, and the remaining account may still be in deficit.
    /// The matching owner must separately stage actual executable liquidity.
    ///
    /// # Errors
    /// Returns an error if it encounters funded/initial-only deficits, risk increases, flips,
    /// stale terms, mismatched evidence or duplicate trades. Financial state is atomic.
    pub fn execute_cash_liquidation(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<FinancialReceipt> {
        self.try_execute_cash_liquidation(projection, book, event, now)?
            .context("cash asset liquidation would not improve maintenance coverage")
    }

    /// Try a forced reduction. In mixed mode, selling settled stock or closing
    /// premium options is allowed only if the resulting maintenance gap
    /// strictly improves without creating or deepening a negative cash balance.
    /// An uneconomic slice returns None without changing state or liquidity.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent execution evidence or an unauthorized
    /// reduction.
    pub fn try_execute_cash_liquidation(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<Option<FinancialReceipt>> {
        self.check(projection, now)?;
        anyhow::ensure!(
            self.open.is_empty()
                && self.cash_open.is_empty()
                && projection.reserved_bond_orders().next().is_none(),
            "cancel all active orders before liquidation"
        );
        let before = self.collateral(projection, book, now)?;
        anyhow::ensure!(
            matches!(
                before.cash_status(),
                FuturesCashMarginStatus::MaintenanceDeficit | FuturesCashMarginStatus::NegativeCash
            ),
            "no cash maintenance breach"
        );
        let FinancialAction::Fill {
            position_id,
            instrument,
            terms_id,
            treatment,
            delta,
            price,
            accrued_per_bond,
            commission,
            ..
        } = &event.action
        else {
            anyhow::bail!("liquidation requires explicit futures fill");
        };
        let position = projection
            .position(position_id)
            .context("missing liquidation position")?;
        let terms = book.resolve(*instrument, now, now)?;
        let quantity = position.quantity();
        let foreign_spot = self.mixed_cash
            && *treatment == PositionTreatment::Spot
            && position.currency() != self.currency;
        anyhow::ensure!(
            event.effective_at == now
                && event.available_at == now
                && position.instrument() == *instrument
                && position.treatment() == *treatment
                && (matches!(treatment, PositionTreatment::Futures(_))
                    || self.mixed_cash
                        && matches!(
                            treatment,
                            PositionTreatment::MarginedOption(_)
                                | PositionTreatment::Spot
                                | PositionTreatment::PremiumOption
                        ))
                && (*treatment != PositionTreatment::Spot || quantity > Decimal::ZERO)
                && !quantity.is_zero()
                && !delta.is_zero()
                && quantity.is_sign_negative() != delta.is_sign_negative()
                && delta.abs() <= quantity.abs()
                && terms.id == *terms_id
                && delta
                    .abs()
                    .checked_rem(terms.money.lot_size)
                    .is_some_and(|r| r.is_zero())
                && accrued_per_bond.is_none()
                && terms.money.currency == position.currency()
                && commission.currency == position.currency()
                && (position.currency() == self.currency || foreign_spot)
                && commission.amount_nanos >= 0,
            "liquidation must strictly reduce the retained futures cycle"
        );
        terms
            .money
            .consideration(*price, delta.abs(), QuantityUnit::Native)?;
        let cash_asset = matches!(
            treatment,
            PositionTreatment::Spot | PositionTreatment::PremiumOption
        );

        if cash_asset {
            anyhow::ensure!(
                *price > Decimal::ZERO,
                "nonpositive cash asset liquidation price"
            );
        }
        let settlement_currency = commission.currency;
        let mut staged = projection.clone();
        let receipt = staged.apply(book, event)?;
        anyhow::ensure!(
            receipt.revision > projection.revision(),
            "duplicate liquidation"
        );
        let after = self.collateral(&staged, book, now)?;
        anyhow::ensure!(
            after.position_initial.amount_nanos <= before.position_initial.amount_nanos
                && after.position_maintenance.amount_nanos
                    <= before.position_maintenance.amount_nanos,
            "liquidation increased position collateral requirement"
        );

        if cash_asset {
            let improves_maintenance = after.improves_maintenance_over(before)?;
            // Foreign sales credit only their settlement wallet. Without
            // an eligible FX haircut mark they cannot repair RUB maintenance.
            // A negative RUB balance requires actual conversion, not credit.
            if foreign_spot {
                let currency = settlement_currency;
                let prior_foreign = projection
                    .balance(currency)
                    .context("missing foreign liquidation wallet")?;
                let next_foreign = staged
                    .balance(currency)
                    .context("missing staged foreign liquidation wallet")?;

                if next_foreign <= prior_foreign
                    || after.cash != before.cash
                    || before.cash.amount_nanos < 0
                    || !improves_maintenance
                {
                    return Ok(None);
                }
            }

            if !improves_maintenance
                || (after.cash.amount_nanos < 0
                    && after.cash.amount_nanos <= before.cash.amount_nanos)
            {
                return Ok(None);
            }
            // A premium buyback may not turn a nonnegative wallet negative.
            if before.cash.amount_nanos >= 0 && after.cash.amount_nanos < 0 {
                return Ok(None);
            }
        }
        *projection = staged;
        self.last_at = Some(now);
        Ok(Some(receipt))
    }

    /// Atomically sell settled foreign spot title and convert part of the net
    /// proceeds into RUB. Neither journal event commits unless actual cash
    /// and maintenance coverage improve. The caller owns both liquidity bounds.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent clocks, currencies, title or execution
    /// evidence.
    pub fn try_execute_foreign_spot_fx_liquidation(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        sale: FinancialEvent,
        conversion: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<Option<FinancialReceipt>> {
        anyhow::ensure!(
            self.mixed_cash,
            "paired liquidation requires mixed cash accounting"
        );
        self.check(projection, now)?;
        anyhow::ensure!(
            self.open.is_empty()
                && self.cash_open.is_empty()
                && projection.reserved_bond_orders().next().is_none(),
            "cancel open orders before paired liquidation"
        );
        let before = self.collateral(projection, book, now)?;
        anyhow::ensure!(
            matches!(
                before.cash_status(),
                FuturesCashMarginStatus::MaintenanceDeficit | FuturesCashMarginStatus::NegativeCash
            ),
            "no paired liquidation maintenance breach"
        );
        let FinancialAction::Fill {
            position_id,
            instrument,
            terms_id,
            treatment,
            delta,
            price,
            accrued_per_bond,
            commission,
            ..
        } = &sale.action
        else {
            anyhow::bail!("expected paired spot sale");
        };
        let FinancialAction::FxConversion {
            foreign,
            rub_per_unit,
            commission: fx_fee,
        } = &conversion.action
        else {
            anyhow::bail!("expected paired FX conversion");
        };
        let position = projection
            .position(position_id)
            .context("missing paired liquidation position")?;
        let terms = book.resolve(*instrument, now, now)?;
        let currency = position.currency();
        anyhow::ensure!(
            sale.effective_at == now
                && sale.available_at == now
                && conversion.effective_at == now
                && conversion.available_at == now
                && sale.sequence.checked_add(1) == Some(conversion.sequence)
                && sale.expected_revision.checked_add(1) == Some(conversion.expected_revision)
                && position.instrument() == *instrument
                && position.treatment() == PositionTreatment::Spot
                && *treatment == PositionTreatment::Spot
                && currency != self.currency
                && terms.id == *terms_id
                && terms.money.currency == currency
                && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
                && *delta < Decimal::ZERO
                && delta.abs() <= position.quantity()
                && delta
                    .abs()
                    .checked_rem(terms.money.lot_size)
                    .is_some_and(|r| r.is_zero())
                && *price > Decimal::ZERO
                && accrued_per_bond.is_none()
                && commission.currency == currency
                && commission.amount_nanos >= 0
                && foreign.currency == currency
                && foreign.amount_nanos < 0
                && fx_fee.currency == self.currency
                && fx_fee.amount_nanos >= 0,
            "invalid paired liquidation evidence"
        );
        let net = terms
            .money
            .consideration(*price, delta.abs(), QuantityUnit::Native)?
            .checked_sub(*commission)?;
        let quantity = foreign
            .amount_nanos
            .checked_neg()
            .context("paired FX quantity overflow")?;
        let gross_rub = foreign
            .convert_at_rate(self.currency, *rub_per_unit)?
            .amount_nanos
            .checked_neg()
            .context("paired FX proceeds overflow")?;

        if net.amount_nanos <= 0 || quantity > net.amount_nanos || gross_rub <= fx_fee.amount_nanos
        {
            return Ok(None);
        }
        let prior_foreign = projection
            .balance(currency)
            .context("missing paired foreign wallet")?;
        let mut staged = projection.clone();
        let sold = staged.apply(book, sale)?;
        anyhow::ensure!(
            sold.revision > projection.revision(),
            "duplicate paired spot sale"
        );
        let receipt = staged.apply(book, conversion)?;
        anyhow::ensure!(receipt.revision > sold.revision, "duplicate paired FX sale");
        let after = self.collateral(&staged, book, now)?;
        let improves_maintenance = after.improves_maintenance_over(before)?;
        if after.cash.amount_nanos <= before.cash.amount_nanos
            || !improves_maintenance
            || staged
                .balance(currency)
                .is_none_or(|balance| balance < prior_foreign)
            || after.position_initial.amount_nanos > before.position_initial.amount_nanos
            || after.position_maintenance.amount_nanos > before.position_maintenance.amount_nanos
        {
            return Ok(None);
        }
        *projection = staged;
        self.last_at = Some(now);
        Ok(Some(receipt))
    }

    /// Convert owned foreign cash into RUB during a maintenance breach.
    /// The caller supplies an executable bid and a bounded quantity. A sale
    /// must improve actual cash and maintenance coverage after losing the
    /// FX collateral credit; rejected sales leave the journal unchanged.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent evidence, clocks, ownership or margin
    /// state.
    pub fn try_execute_fx_liquidation(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<Option<FinancialReceipt>> {
        anyhow::ensure!(
            self.mixed_cash,
            "FX liquidation requires mixed cash accounting"
        );
        self.check(projection, now)?;
        anyhow::ensure!(
            self.open.is_empty()
                && self.cash_open.is_empty()
                && projection.reserved_bond_orders().next().is_none(),
            "cancel open orders before FX liquidation"
        );
        let before = self.collateral(projection, book, now)?;
        anyhow::ensure!(
            matches!(
                before.cash_status(),
                FuturesCashMarginStatus::MaintenanceDeficit | FuturesCashMarginStatus::NegativeCash
            ),
            "no FX liquidation maintenance breach"
        );
        let FinancialAction::FxConversion {
            foreign,
            rub_per_unit,
            commission,
        } = &event.action
        else {
            anyhow::bail!("expected executed FX sale");
        };
        anyhow::ensure!(
            event.effective_at == now
                && event.available_at == now
                && foreign.currency != self.currency
                && foreign.amount_nanos < 0
                && commission.currency == self.currency
                && commission.amount_nanos >= 0
                && projection
                    .balance(foreign.currency)
                    .is_some_and(|balance| foreign
                        .amount_nanos
                        .checked_neg()
                        .is_some_and(|quantity| quantity <= balance)),
            "invalid forced FX sale"
        );
        let gross = foreign
            .convert_at_rate(self.currency, *rub_per_unit)?
            .amount_nanos
            .checked_neg()
            .context("FX liquidation proceeds overflow")?;

        if gross <= commission.amount_nanos {
            return Ok(None);
        }
        let mut staged = projection.clone();
        let receipt = staged.apply(book, event)?;
        anyhow::ensure!(
            receipt.revision > projection.revision(),
            "duplicate forced FX sale"
        );
        let after = self.collateral(&staged, book, now)?;
        let improves_maintenance = after.improves_maintenance_over(before)?;
        if after.cash.amount_nanos <= before.cash.amount_nanos || !improves_maintenance {
            return Ok(None);
        }
        *projection = staged;
        self.last_at = Some(now);
        Ok(Some(receipt))
    }

    /// Reserve a forced sale of already settled bond title. Proceeds are
    /// unavailable until the published settlement timestamp; commission
    /// must be covered by current cash. No borrowing or new risk is admitted.
    ///
    /// # Errors
    /// Returns an error if it encounters inconsistent clocks, execution evidence, or ownership.
    pub fn try_reserve_bond_liquidation(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<Option<FinancialReceipt>> {
        anyhow::ensure!(
            self.mixed_cash,
            "bond liquidation requires mixed cash accounting"
        );
        self.check(projection, now)?;
        anyhow::ensure!(
            self.open.is_empty()
                && self.cash_open.is_empty()
                && projection.reserved_bond_orders().next().is_none(),
            "cancel open orders before bond liquidation"
        );
        let before = self.collateral(projection, book, now)?;
        anyhow::ensure!(
            before.cash_status() == FuturesCashMarginStatus::MaintenanceDeficit,
            "delayed bond liquidation requires nonnegative cash and a maintenance breach"
        );
        let FinancialAction::ReserveBondFill {
            position_id,
            quote,
            delta,
            commission,
            ..
        } = &event.action
        else {
            anyhow::bail!("expected bond sale reservation");
        };
        let position = projection
            .position(position_id)
            .context("missing liquidation bond title")?;
        anyhow::ensure!(
            event.effective_at == now
                && event.available_at == now
                && quote.trade_at == now
                && now < quote.settlement_at
                && position.instrument() == quote.instrument
                && position.treatment() == PositionTreatment::Bond
                && *delta < Decimal::ZERO
                && delta.abs() <= projection.untendered_bond_title(position_id)?
                && projection
                    .buyback_settlement_at(position_id)
                    .is_none_or(|at| quote.settlement_at < at)
                && commission.currency == self.currency
                && commission.amount_nanos >= 0,
            "invalid forced bond sale or issuer title reservation"
        );

        if projection
            .pending_bond_fills()
            .any(|fill| fill.position_id == *position_id)
        {
            return Ok(None);
        }
        let terms = book.resolve(quote.instrument, now, now)?;
        anyhow::ensure!(
            delta
                .abs()
                .checked_rem(terms.money.lot_size)
                .is_some_and(|r| r.is_zero()),
            "invalid bond liquidation lot"
        );
        let gross = quote
            .consideration(book, delta.abs(), QuantityUnit::Native)?
            .dirty()?;
        let fee_coverage = before
            .premium_reserve
            .checked_add(before.bond_settlement_reserve)?
            .checked_add(*commission)?;
        if gross.amount_nanos <= commission.amount_nanos
            || before.cash.amount_nanos < fee_coverage.amount_nanos
        {
            return Ok(None);
        }
        let commission = *commission;
        let mut staged = projection.clone();
        let receipt = staged.apply(book, event)?;
        anyhow::ensure!(
            receipt.revision > projection.revision(),
            "duplicate forced bond sale"
        );
        let after = self.collateral(&staged, book, now)?;
        anyhow::ensure!(
            after.cash == before.cash
                && after.bond_settlement_reserve
                    == before.bond_settlement_reserve.checked_add(commission)?,
            "bond sale credited cash before settlement or changed fee reserve"
        );
        *projection = staged;
        self.last_at = Some(now);
        Ok(Some(receipt))
    }

    /// Admit an independently evidenced full fill. The exact position and
    /// remaining collateral are staged before either owner is committed.
    /// No liquidity is consumed here; a matching engine must stage its book.
    ///
    /// # Errors
    /// Returns an error if the operation encounters invalid order evidence, fees, terms, or
    /// insufficient remaining collateral.
    pub fn execute(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        id: &str,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<FinancialReceipt> {
        self.execute_quantity(projection, book, id, event, now, false)
    }

    /// Apply a positive partial execution and retain the unused fee ceiling
    /// and directional collateral for the remaining native contracts.
    /// Full fills retain the separate strict execute API.
    /// # Errors
    /// Returns an error if it encounters invalid size, stale terms, limit, commission and cash
    /// deficits.
    pub fn execute_partial(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        id: &str,
        event: FinancialEvent,
        now: UnixNanos,
    ) -> anyhow::Result<FinancialReceipt> {
        self.execute_quantity(projection, book, id, event, now, true)
    }

    fn execute_quantity(
        &mut self,
        projection: &mut FinancialProjection,
        book: &TermsBook,
        id: &str,
        event: FinancialEvent,
        now: UnixNanos,
        partial: bool,
    ) -> anyhow::Result<FinancialReceipt> {
        self.check(projection, now)?;
        let order = self.open.get(id).context("unknown futures reservation")?;
        self.order_margin(book, order, now)?;
        let FinancialAction::Fill {
            position_id,
            instrument,
            terms_id,
            treatment,
            delta,
            price,
            accrued_per_bond,
            commission,
            ..
        } = &event.action
        else {
            anyhow::bail!("expected futures fill");
        };
        let quantity = delta.abs();
        let terms = book.resolve(order.instrument, now, now)?;
        anyhow::ensure!(
            quantity > Decimal::ZERO
                && quantity
                    .checked_rem(terms.money.lot_size)
                    .is_some_and(|r| r.is_zero())
                && if partial {
                    quantity < order.quantity
                } else {
                    quantity == order.quantity
                },
            "invalid futures execution quantity"
        );
        anyhow::ensure!(
            event.effective_at == now
                && event.available_at == now
                && position_id == &order.position_id
                && *instrument == order.instrument
                && terms_id == &order.terms_id
                && *treatment == PositionTreatment::Futures(order.formula)
                && *delta == signed(order.side, quantity)
                && accrued_per_bond.is_none()
                && commission.currency == self.currency
                && commission.amount_nanos <= order.fee_bound.amount_nanos
                && match order.side {
                    Side::Buy => *price <= order.limit,
                    Side::Sell => *price >= order.limit,
                },
            "futures fill differs from reservation"
        );
        // Recompute the position direction on every slice: an unrelated
        // writer may have changed the cycle since reservation.
        if let Some(position) = projection.position(&order.position_id) {
            anyhow::ensure!(
                position.instrument() == order.instrument
                    && position.treatment() == PositionTreatment::Futures(order.formula)
                    && !position.quantity().is_zero(),
                "invalid retained futures cycle"
            );
            let next_qty = quantity_add(position.quantity(), *delta)
                .context("futures fill quantity not exactly representable")?;
            anyhow::ensure!(
                next_qty.is_zero()
                    || next_qty.is_sign_negative() == position.quantity().is_sign_negative(),
                "futures position flip requires explicit split"
            );

            if partial {
                let remainder = quantity_add(order.quantity, -quantity)
                    .context("futures remainder not exactly representable")?;
                let final_qty = quantity_add(next_qty, signed(order.side, remainder))
                    .context("futures final quantity not exactly representable")?;
                anyhow::ensure!(
                    !next_qty.is_zero()
                        && (final_qty.is_zero()
                            || final_qty.is_sign_negative() == next_qty.is_sign_negative()),
                    "partial execution would strand or reverse a position cycle"
                );
            }
        }
        let fee_used = commission.amount_nanos.max(0);
        let mut staged_projection = projection.clone();
        let receipt = staged_projection.apply(book, event)?;
        anyhow::ensure!(
            receipt.revision > projection.revision(),
            "duplicate futures execution"
        );
        let mut staged = self.clone();
        if partial {
            let remainder = staged
                .open
                .get_mut(id)
                .context("missing staged futures reservation")?;
            remainder.quantity = quantity_add(remainder.quantity, -quantity)
                .context("futures remainder not exactly representable")?;
            remainder.fee_bound.amount_nanos = remainder
                .fee_bound
                .amount_nanos
                .checked_sub(fee_used)
                .context("futures fee ceiling overflow")?;
        } else {
            staged.open.remove(id);
            staged.admission_order.shift_remove(id);
        }
        staged.last_at = Some(now);
        anyhow::ensure!(
            staged
                .collateral(&staged_projection, book, now)?
                .available()?
                .amount_nanos
                >= 0,
            "insufficient futures collateral after execution"
        );
        *projection = staged_projection;
        *self = staged;
        Ok(receipt)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::financial::{DatedTerms, MarginRates, MoneyTerms};

    #[rstest::rstest]
    fn maintenance_improvement_handles_unrepresentable_deficit() {
        let currency: Currency = "RUB".parse().unwrap();
        let money = |amount_nanos| ExactMoney {
            currency,
            amount_nanos,
        };
        let zero = money(0);
        let snapshot = |cash, required| FuturesCollateral {
            cash: money(cash),
            position_initial: money(required),
            position_maintenance: money(required),
            fx_margin_credit: zero,
            eligible_order_margin: zero,
            order_reserve: zero,
            cash_order_reserve: zero,
            premium_reserve: zero,
            bond_order_reserve: zero,
            bond_settlement_reserve: zero,
            required: money(required),
        };
        let worst = snapshot(i128::MIN, i128::MAX);
        let less_bad = snapshot(i128::MIN + 1, i128::MAX);
        let boundary = snapshot(i128::MIN, 0);
        assert!(less_bad.improves_maintenance_over(worst).unwrap());
        assert!(!worst.improves_maintenance_over(less_bad).unwrap());
        assert!(boundary.improves_maintenance_over(less_bad).unwrap());
        assert!(!boundary.improves_maintenance_over(boundary).unwrap());
        assert!(
            snapshot(5, 9)
                .improves_maintenance_over(snapshot(2, 8))
                .unwrap()
        );
        assert!(
            !snapshot(5, 9)
                .improves_maintenance_over(snapshot(2, 6))
                .unwrap()
        );
    }

    #[rstest::rstest]
    fn reservation_quantity_arithmetic_rejects_rounded_residuals() {
        let fractional = Decimal::new(1, 1);
        assert!(quantity_add(Decimal::MAX, -fractional).is_err());
        assert!(quantity_add(Decimal::MAX, fractional).is_err());
        assert_eq!(
            quantity_add(Decimal::MAX, -Decimal::ONE).unwrap(),
            Decimal::MAX - Decimal::ONE
        );
        assert_eq!(
            quantity_add(Decimal::new(23, 1), -Decimal::new(12, 1)).unwrap(),
            Decimal::new(11, 1)
        );
    }

    #[rstest::rstest]
    fn fx_collateral_rounds_down_over_full_wallet_range() {
        let half = Decimal::new(5, 1);
        let step = 10_000_000_i128;
        assert_eq!(
            discounted_fx_nanos(i128::MAX, Decimal::ONE, half, 2).unwrap(),
            (i128::MAX / 2 / step) * step
        );
        assert_eq!(
            discounted_fx_nanos(i128::MAX, Decimal::ONE, Decimal::ONE, 9).unwrap(),
            i128::MAX
        );
        assert_eq!(
            discounted_fx_nanos(i128::MAX, Decimal::MAX, Decimal::ZERO, 2).unwrap(),
            0
        );
        assert_eq!(
            discounted_fx_nanos(19_999_999, Decimal::ONE, half, 2).unwrap(),
            0
        );
        assert_eq!(
            discounted_fx_nanos(20_000_000, Decimal::ONE, half, 2).unwrap(),
            step
        );
        assert!(discounted_fx_nanos(i128::MAX, Decimal::from(2), Decimal::ONE, 9).is_err());
        assert!(discounted_fx_nanos(-1, Decimal::ONE, half, 2).is_err());
        assert!(discounted_fx_nanos(1, Decimal::ONE, Decimal::from(2), 2).is_err());
    }

    #[rstest::rstest]
    fn mixed_foreign_cash_orders_exclude_locked_wallet_from_fx_credit() {
        let rub: Currency = "RUB".parse().unwrap();
        let usd: Currency = "USD".parse().unwrap();
        let money = |currency, v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let instrument = "USDSTOCK.MOEX".parse().unwrap();
        let scope = FinancialScope {
            dataset: "foreign-orders".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let book = TermsBook::new(vec![DatedTerms {
            id: "stock".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: usd,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates::default(),
            },
        }])
        .unwrap();
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![money(rub, 1000), money(usd, 0)],
        )
        .unwrap();
        let mut orders = FuturesOrderReservations::new_mixed_cash(scope.clone(), rub).unwrap();
        let event = |seq: u64, at: u64, action| FinancialEvent {
            scope: scope.clone(),
            event_id: format!("event-{seq}"),
            source_sha256: "b".repeat(64),
            effective_at: at.into(),
            available_at: at.into(),
            sequence: seq,
            expected_revision: seq - 1,
            action,
        };
        let conversion = |v| FinancialAction::FxConversion {
            foreign: money(usd, v),
            rub_per_unit: Decimal::from(90),
            commission: money(rub, 0),
        };
        orders
            .apply_mixed_event(
                &mut projection,
                &book,
                event(1, 2, conversion(10)),
                2_u64.into(),
            )
            .unwrap();
        orders
            .set_fx_margin_mark(
                &projection,
                FxMarginMark {
                    currency: usd,
                    source_sha256: "c".repeat(64),
                    observed_at: 2_u64.into(),
                    available_at: 2_u64.into(),
                    valid_until: 20_u64.into(),
                    rub_per_unit: Decimal::from(100),
                    accepted_fraction: Decimal::new(5, 1),
                },
                2_u64.into(),
            )
            .unwrap();
        let intent = |id: &str, position_id: &str, quantity: i64, at: u64| CashOrderIntent {
            id: id.into(),
            position_id: position_id.into(),
            instrument,
            terms_id: "stock".into(),
            source_sha256: "a".repeat(64),
            treatment: PositionTreatment::Spot,
            side: Side::Buy,
            quantity: Decimal::from(quantity),
            limit: Decimal::from(4),
            fee_bound: money(usd, 1),
            at: at.into(),
            expires_at: 10_u64.into(),
        };
        let before = orders
            .reserve_cash(
                &projection,
                &book,
                intent("buy", "stock", 2, 3),
                3_u64.into(),
            )
            .unwrap();
        assert_eq!(before.fx_margin_credit, money(rub, 50));
        assert_eq!(before.cash_order_reserve, money(rub, 0));
        assert!(
            orders
                .reserve_cash(
                    &projection,
                    &book,
                    intent("extra", "another", 1, 3),
                    3_u64.into()
                )
                .is_err()
        );
        assert!(
            orders
                .apply_mixed_event(
                    &mut projection,
                    &book,
                    event(2, 4, conversion(-2)),
                    4_u64.into()
                )
                .is_err()
        );
        assert_eq!(projection.revision(), 1);
        let fill = |seq, at, price, fee| {
            event(
                seq,
                at,
                FinancialAction::Fill {
                    position_id: "stock".into(),
                    instrument,
                    terms_id: "stock".into(),
                    treatment: PositionTreatment::Spot,
                    trade_id: format!("trade-{seq}"),
                    delta: Decimal::ONE,
                    price: Decimal::from(price),
                    accrued_per_bond: None,
                    commission: money(usd, fee),
                },
            )
        };
        orders
            .execute_cash_order(
                &mut projection,
                &book,
                "buy",
                fill(2, 4, 3_i64, 0),
                4_u64.into(),
                true,
            )
            .unwrap();
        assert_eq!(projection.balance(usd), Some(money(usd, 7).amount_nanos));
        assert_eq!(
            orders
                .collateral(&projection, &book, 4_u64.into())
                .unwrap()
                .fx_margin_credit,
            money(rub, 100)
        );
        orders
            .execute_cash_order(
                &mut projection,
                &book,
                "buy",
                fill(3, 5, 4_i64, 1),
                5_u64.into(),
                false,
            )
            .unwrap();
        assert_eq!(projection.balance(usd), Some(money(usd, 2).amount_nanos));
        assert_eq!(
            orders
                .collateral(&projection, &book, 5_u64.into())
                .unwrap()
                .fx_margin_credit,
            money(rub, 100)
        );
        assert!(orders.cash_order("buy").is_none());
    }

    #[rstest::rstest]
    fn mixed_short_premium_option_requires_margin_before_receiving_premium() {
        let currency: Currency = "RUB".parse().unwrap();
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let instrument = "OPT.MOEX".parse().unwrap();
        let scope = FinancialScope {
            dataset: "mixed-option".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let book = TermsBook::new(vec![DatedTerms {
            id: "option".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::CurrencyPerUnit,
                margin: MarginRates {
                    initial_sell: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(80)),
                    initial_buy: None,
                    maintenance_buy: None,
                },
            },
        }])
        .unwrap();
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(210)])
                .unwrap();
        let mut orders = FuturesOrderReservations::new_mixed_cash(scope.clone(), currency).unwrap();
        let intent = |id: &str, side, quantity: i64, at: u64| CashOrderIntent {
            id: id.into(),
            position_id: "short".into(),
            instrument,
            terms_id: "option".into(),
            source_sha256: "a".repeat(64),
            treatment: PositionTreatment::PremiumOption,
            side,
            quantity: Decimal::from(quantity),
            limit: Decimal::from(20),
            fee_bound: money(2),
            at: at.into(),
            expires_at: 10_u64.into(),
        };
        assert!(
            orders
                .reserve_cash(
                    &projection,
                    &book,
                    intent("too-large", Side::Sell, 3, 2),
                    2_u64.into()
                )
                .is_err()
        );
        let before = orders
            .reserve_cash(
                &projection,
                &book,
                intent("sell", Side::Sell, 2, 2),
                2_u64.into(),
            )
            .unwrap();
        assert_eq!(before.cash_order_reserve, money(202));
        assert_eq!(before.available().unwrap(), money(8));
        let fill = |seq: u64, at: u64, delta: i64| FinancialEvent {
            scope: scope.clone(),
            event_id: format!("fill-{seq}"),
            source_sha256: "b".repeat(64),
            effective_at: at.into(),
            available_at: at.into(),
            sequence: seq,
            expected_revision: seq - 1,
            action: FinancialAction::Fill {
                position_id: "short".into(),
                instrument,
                terms_id: "option".into(),
                treatment: PositionTreatment::PremiumOption,
                trade_id: format!("trade-{seq}"),
                delta: Decimal::from(delta),
                price: Decimal::from(20),
                accrued_per_bond: None,
                commission: money(1),
            },
        };
        orders
            .execute_cash_order(
                &mut projection,
                &book,
                "sell",
                fill(1, 3, -1),
                3_u64.into(),
                true,
            )
            .unwrap();
        let partial = orders.collateral(&projection, &book, 3_u64.into()).unwrap();
        assert_eq!(partial.cash, money(229));
        assert_eq!(partial.position_initial, money(100));
        assert_eq!(partial.cash_order_reserve, money(101));
        let residual = orders.cash_order("sell").unwrap();
        assert_eq!(residual.quantity, Decimal::ONE);
        assert_eq!(residual.fee_bound, money(1));
        assert!(
            orders
                .execute_cash_order(
                    &mut projection,
                    &book,
                    "sell",
                    fill(1, 3, -1),
                    3_u64.into(),
                    false
                )
                .is_err()
        );
        assert_eq!(projection.revision(), 1);
        assert_eq!(
            orders.collateral(&projection, &book, 3_u64.into()).unwrap(),
            partial
        );
        orders
            .execute_cash_order(
                &mut projection,
                &book,
                "sell",
                fill(2, 4, -1),
                4_u64.into(),
                false,
            )
            .unwrap();
        assert_eq!(
            projection.position("short").unwrap().quantity(),
            Decimal::from(-2)
        );
        let full = orders.collateral(&projection, &book, 4_u64.into()).unwrap();
        assert_eq!(full.cash, money(248));
        assert_eq!(full.position_initial, money(200));
        assert!(
            orders
                .reserve_cash(
                    &projection,
                    &book,
                    intent("flip", Side::Buy, 3, 5),
                    5_u64.into()
                )
                .is_err()
        );
        let close = orders
            .reserve_cash(
                &projection,
                &book,
                intent("close", Side::Buy, 2, 5),
                5_u64.into(),
            )
            .unwrap();
        assert_eq!(close.cash_order_reserve, money(42));
        orders
            .execute_cash_order(
                &mut projection,
                &book,
                "close",
                fill(3, 6, 2),
                6_u64.into(),
                false,
            )
            .unwrap();
        assert_eq!(
            projection.position("short").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            orders
                .collateral(&projection, &book, 6_u64.into())
                .unwrap()
                .available()
                .unwrap(),
            money(207)
        );
    }

    fn reservation_fixture() -> (FinancialScope, TermsBook, FuturesOrderIntent) {
        let currency: Currency = "RUB".parse().unwrap();
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let instrument: InstrumentId = "FUT.MOEX".parse().unwrap();
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: "MOEX-001".into(),
        };
        let book = TermsBook::new(vec![DatedTerms {
            id: "future".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::ONE,
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::from(10),
                },
                margin: MarginRates {
                    initial_buy: Some(Decimal::from(150)),
                    initial_sell: Some(Decimal::from(180)),
                    maintenance_buy: Some(Decimal::from(100)),
                    maintenance_sell: Some(Decimal::from(120)),
                },
            },
        }])
        .unwrap();
        let formula = VariationFormula::PriceDifferenceCurrentPointValue;
        let intent = FuturesOrderIntent {
            id: "first".into(),
            position_id: "long".into(),
            instrument,
            terms_id: "future".into(),
            source_sha256: "a".repeat(64),
            formula,
            side: Side::Buy,
            quantity: Decimal::ONE,
            limit: Decimal::from(100),
            fee_bound: money(5),
            at: 2_u64.into(),
            expires_at: 5_u64.into(),
        };
        (scope, book, intent)
    }

    #[rstest::rstest]
    fn reservation_priority_survives_recovery_and_changes_only_on_success() {
        let (scope, book, mut first) = reservation_fixture();
        let currency = first.fee_bound.currency;
        let wallet = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 1_000_000_000_000,
            }],
        )
        .unwrap();
        let mut orders = FuturesOrderReservations::new(scope, currency).unwrap();
        first.id = "z".into();
        let at = first.at;
        let second = FuturesOrderIntent {
            id: "a".into(),
            position_id: "other".into(),
            ..first.clone()
        };
        orders.reserve(&wallet, &book, first.clone(), at).unwrap();
        orders.reserve(&wallet, &book, second, at).unwrap();
        let (bytes, digest) = orders.capture_checkpoint(&wallet, &book, at).unwrap();
        let mut restored =
            FuturesOrderReservations::restore_checkpoint(&bytes, &digest, &wallet, &book, at)
                .unwrap();
        assert_eq!(restored.admission_rank("z"), Some(0));
        assert_eq!(restored.admission_rank("a"), Some(1));

        let mut checkpoint: ReservationCheckpoint = serde_json::from_slice(&bytes).unwrap();
        let mut restore = |queue: Vec<&str>| {
            checkpoint.admission_order = queue.into_iter().map(String::from).collect();
            let data = serde_json::to_vec(&checkpoint).unwrap();
            let hash = blake3::hash(&data).to_hex();
            FuturesOrderReservations::restore_checkpoint(&data, hash.as_str(), &wallet, &book, at)
        };

        for invalid in [
            vec!["z"],
            vec!["z", "z"],
            vec!["z", "unknown"],
            vec!["a", "z"],
        ] {
            assert!(restore(invalid).is_err());
        }
        let legacy = restore(vec![]).unwrap();
        assert_eq!(legacy.admission_rank("a"), Some(0));
        assert_eq!(legacy.admission_rank("z"), Some(1));

        let treatment = PositionTreatment::Futures(first.formula);
        assert!(
            restored
                .replace_limit(&wallet, &book, first.clone(), treatment, at)
                .is_err()
        );
        assert_eq!(
            restored.capture_checkpoint(&wallet, &book, at).unwrap(),
            (bytes, digest)
        );
        first.limit = Decimal::from(101);
        restored
            .replace_limit(&wallet, &book, first.clone(), treatment, at)
            .unwrap();
        assert_eq!(restored.admission_rank("z"), Some(1));
        restored.cancel("a", at).unwrap();
        assert_eq!(restored.admission_rank("a"), None);
        assert_eq!(restored.admission_rank("z"), Some(0));
        restored.expire(first.expires_at).unwrap();
        assert_eq!(restored.admission_rank("z"), None);
    }

    #[rstest::rstest]
    fn everdeep_futures_reservation_is_atomic_and_releases_on_fill_or_cancel() {
        let (scope, book, base) = reservation_fixture();
        let currency = base.fee_bound.currency;
        let instrument = base.instrument;
        let formula = base.formula;
        let money = |v: i128| ExactMoney {
            currency,
            amount_nanos: v * 1_000_000_000,
        };
        let mut projection =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(300)])
                .unwrap();
        let mut orders = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let intent = |id: &str, position_id: &str, side| FuturesOrderIntent {
            id: id.into(),
            position_id: position_id.into(),
            side,
            ..base.clone()
        };
        let first = intent("first", "long", Side::Buy);
        let second = intent("second", "short", Side::Sell);
        let snapshot = orders
            .reserve(&projection, &book, first.clone(), 2_u64.into())
            .unwrap();
        assert_eq!(snapshot.order_reserve, money(155));
        assert_eq!(snapshot.available().unwrap(), money(145));
        assert!(
            orders
                .reserve(&projection, &book, second.clone(), 2_u64.into())
                .is_err()
        );
        assert_eq!(
            orders.collateral(&projection, &book, 2_u64.into()).unwrap(),
            snapshot
        );
        let mut modified = orders.clone();
        let amend = |orders: &mut FuturesOrderReservations, order| {
            orders.replace_limit(
                &projection,
                &book,
                order,
                PositionTreatment::Futures(formula),
                3_u64.into(),
            )
        };
        let mut revised = first.clone();
        revised.at = 3_u64.into();
        revised.quantity = Decimal::from(2);
        assert!(amend(&mut modified, revised.clone()).is_err());
        assert_eq!(modified.order("first"), Some(&first));
        revised.quantity = Decimal::ONE;
        revised.limit = Decimal::from(99);
        revised.fee_bound = money(6);
        assert_eq!(
            amend(&mut modified, revised.clone()).unwrap().order_reserve,
            money(156)
        );
        assert_eq!(modified.order("first"), Some(&revised));
        let mut wrong = revised.clone();
        wrong.limit = Decimal::from(98);
        wrong.position_id = "other".into();
        assert!(amend(&mut modified, wrong).is_err());
        assert_eq!(modified.order("first"), Some(&revised));
        modified.cancel("first", 3_u64.into()).unwrap();
        revised.limit = Decimal::from(97);
        assert!(amend(&mut modified, revised).is_err());
        orders.cancel("first", 2_u64.into()).unwrap();
        let (bytes, digest) = orders
            .capture_checkpoint(&projection, &book, 2_u64.into())
            .unwrap();
        orders = FuturesOrderReservations::restore_checkpoint(
            &bytes,
            &digest,
            &projection,
            &book,
            2_u64.into(),
        )
        .unwrap();
        assert!(
            orders
                .reserve(&projection, &book, first, 2_u64.into())
                .is_err()
        );
        assert_eq!(
            orders
                .reserve(&projection, &book, second, 2_u64.into())
                .unwrap()
                .order_reserve,
            money(185)
        );
        let event = |price: i64, fee: i128| FinancialEvent {
            scope: scope.clone(),
            event_id: "fill".into(),
            source_sha256: "b".repeat(64),
            effective_at: 3_u64.into(),
            available_at: 3_u64.into(),
            sequence: 1,
            expected_revision: 0,
            action: FinancialAction::Fill {
                position_id: "short".into(),
                instrument,
                terms_id: "future".into(),
                treatment: PositionTreatment::Futures(formula),
                trade_id: "trade".into(),
                delta: -Decimal::ONE,
                price: Decimal::from(price),
                accrued_per_bond: None,
                commission: money(fee),
            },
        };
        assert!(
            orders
                .execute(&mut projection, &book, "second", event(99, 5), 3_u64.into())
                .is_err()
        );
        assert!(
            orders
                .execute(
                    &mut projection,
                    &book,
                    "second",
                    event(100, 6),
                    3_u64.into()
                )
                .is_err()
        );
        assert_eq!(projection.revision(), 0);
        orders
            .execute(
                &mut projection,
                &book,
                "second",
                event(100, 5),
                3_u64.into(),
            )
            .unwrap();
        let after = orders.collateral(&projection, &book, 3_u64.into()).unwrap();
        assert_eq!(after.cash, money(295));
        assert_eq!(after.order_reserve, money(0));
        assert_eq!(after.position_initial, money(180));
        assert_eq!(after.position_maintenance, money(120));
        assert_eq!(after.available().unwrap(), money(115));
        assert!(
            orders
                .execute(
                    &mut projection,
                    &book,
                    "second",
                    event(100, 5),
                    3_u64.into()
                )
                .is_err()
        );

        // Two separate trades consume one reservation and its cumulative fee
        // ceiling. A repeated event must not reduce the remaining quantity.
        let mut partial = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let mut wallet =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(1000)])
                .unwrap();
        let mut order = intent("partial", "short", Side::Sell);
        order.quantity = Decimal::from(2);
        partial
            .reserve(&wallet, &book, order, 2_u64.into())
            .unwrap();
        let slice = event(100, 2);
        partial
            .execute_partial(&mut wallet, &book, "partial", slice.clone(), 3_u64.into())
            .unwrap();
        assert_eq!(partial.admission_rank("partial"), Some(0));
        let remainder = partial.order("partial").unwrap();
        assert_eq!(remainder.quantity, Decimal::ONE);
        assert_eq!(remainder.fee_bound, money(3));
        let snapshot = partial.collateral(&wallet, &book, 3_u64.into()).unwrap();
        let at = 3_u64.into();
        let (bytes, digest) = partial.capture_checkpoint(&wallet, &book, at).unwrap();
        let archive = super::super::capture_financial_archive(&wallet, &book).unwrap();
        let (restored_wallet, restored_book) = super::super::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope,
            CashAuthority::Calculated,
            archive.revision,
        )
        .unwrap();
        let restored = FuturesOrderReservations::restore_checkpoint(
            &bytes,
            &digest,
            &restored_wallet,
            &restored_book,
            at,
        )
        .unwrap();
        assert_eq!(restored.order("partial"), partial.order("partial"));
        assert_eq!(
            restored
                .collateral(&restored_wallet, &restored_book, at)
                .unwrap(),
            snapshot
        );
        assert_eq!(
            restored
                .capture_checkpoint(&restored_wallet, &restored_book, at)
                .unwrap(),
            (bytes.clone(), digest.clone())
        );
        assert!(
            FuturesOrderReservations::restore_checkpoint(
                &bytes[..bytes.len() - 1],
                &digest,
                &wallet,
                &book,
                at
            )
            .is_err()
        );
        assert!(
            FuturesOrderReservations::restore_checkpoint(
                &bytes,
                &digest,
                &wallet,
                &book,
                4_u64.into()
            )
            .is_err()
        );
        assert!(
            FuturesOrderReservations::restore_checkpoint(&bytes, &digest, &projection, &book, at)
                .is_err()
        );
        let (package, commitment) = restored
            .capture_recovery_package(&restored_wallet, &restored_book, at)
            .unwrap();
        let (recovered_wallet, recovered_book, recovered_orders) =
            FuturesOrderReservations::restore_recovery_package(
                &package,
                &commitment,
                &scope,
                1,
                at,
            )
            .unwrap();
        assert_eq!(
            recovered_orders
                .collateral(&recovered_wallet, &recovered_book, at)
                .unwrap(),
            snapshot
        );
        assert_eq!(
            recovered_orders
                .capture_recovery_package(&recovered_wallet, &recovered_book, at)
                .unwrap(),
            (package.clone(), commitment.clone())
        );
        assert!(
            FuturesOrderReservations::restore_recovery_package(
                &package,
                &commitment,
                &scope,
                0,
                at
            )
            .is_err()
        );
        assert!(
            FuturesOrderReservations::restore_recovery_package(
                &package,
                &commitment,
                &scope,
                1,
                4_u64.into()
            )
            .is_err()
        );
        let mut malformed = package.clone();
        malformed[8..16].copy_from_slice(&u64::MAX.to_le_bytes());
        let malformed_digest = blake3::hash(&malformed).to_hex().to_string();
        assert!(
            FuturesOrderReservations::restore_recovery_package(
                &malformed,
                &malformed_digest,
                &scope,
                1,
                at
            )
            .is_err()
        );
        let mut trailing = package.clone();
        trailing.push(0);
        let trailing_digest = blake3::hash(&trailing).to_hex().to_string();
        assert!(
            FuturesOrderReservations::restore_recovery_package(
                &trailing,
                &trailing_digest,
                &scope,
                1,
                at
            )
            .is_err()
        );
        assert!(
            FuturesOrderReservations::restore_recovery_package(
                &package[..package.len() - 1],
                &commitment,
                &scope,
                1,
                at
            )
            .is_err()
        );
        #[cfg(unix)]
        {
            let directory = tempfile::tempdir().unwrap();
            let persisted = recovered_orders
                .persist_recovery_package(directory.path(), &recovered_wallet, &recovered_book, at)
                .unwrap();
            assert_eq!(persisted, commitment);
            assert_eq!(
                recovered_orders
                    .persist_recovery_package(
                        directory.path(),
                        &recovered_wallet,
                        &recovered_book,
                        at
                    )
                    .unwrap(),
                persisted
            );
            let (disk_wallet, disk_book, disk_orders) =
                FuturesOrderReservations::load_recovery_package(
                    directory.path(),
                    &persisted,
                    &scope,
                    1,
                    at,
                )
                .unwrap();
            assert_eq!(
                disk_orders
                    .collateral(&disk_wallet, &disk_book, at)
                    .unwrap(),
                snapshot
            );
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
            let head = recovered_orders
                .prepare_recovery_head(
                    directory.path(),
                    &recovered_wallet,
                    &recovered_book,
                    at,
                    None,
                )
                .unwrap();
            assert_eq!(head.generation(), 1);
            assert_eq!(head.digest(), persisted);
            assert_eq!(
                recovered_orders
                    .prepare_recovery_head(
                        directory.path(),
                        &recovered_wallet,
                        &recovered_book,
                        at,
                        Some(&head)
                    )
                    .unwrap(),
                head
            );
            let mut canceled = disk_orders;
            canceled.cancel("partial", at).unwrap();
            let successor = canceled
                .prepare_recovery_head(directory.path(), &disk_wallet, &disk_book, at, Some(&head))
                .unwrap();
            assert_eq!(successor.generation(), 2);
            assert_eq!(successor.revision(), head.revision());
            assert_ne!(successor.digest(), head.digest());
            assert!(
                FuturesOrderReservations::load_recovery_head(directory.path(), &head, 2, &scope)
                    .is_err()
            );
            let (_, _, restored_canceled) = FuturesOrderReservations::load_recovery_head(
                directory.path(),
                &successor,
                2,
                &scope,
            )
            .unwrap();
            assert!(restored_canceled.order("partial").is_none());
            let committed = recovered_orders
                .commit_recovery_head(
                    directory.path(),
                    &recovered_wallet,
                    &recovered_book,
                    at,
                    None,
                )
                .unwrap();
            assert_eq!(committed, head);
            assert_eq!(
                FuturesOrderReservations::read_recovery_head(directory.path()).unwrap(),
                Some(head.clone())
            );
            assert!(
                canceled
                    .commit_recovery_head(directory.path(), &disk_wallet, &disk_book, at, None)
                    .is_err()
            );
            let committed_next = canceled
                .commit_recovery_head(directory.path(), &disk_wallet, &disk_book, at, Some(&head))
                .unwrap();
            assert_eq!(committed_next, successor);
            assert!(
                recovered_orders
                    .commit_recovery_head(
                        directory.path(),
                        &recovered_wallet,
                        &recovered_book,
                        at,
                        Some(&head)
                    )
                    .is_err()
            );
            assert_eq!(
                FuturesOrderReservations::read_recovery_head(directory.path()).unwrap(),
                Some(successor.clone())
            );
            assert!(
                FuturesOrderReservations::load_recovery_package(
                    directory.path(),
                    "../invalid",
                    &scope,
                    1,
                    at
                )
                .is_err()
            );
            assert!(
                FuturesOrderReservations::load_recovery_package(
                    directory.path(),
                    &persisted,
                    &scope,
                    0,
                    at
                )
                .is_err()
            );
            let target = directory.path().join(format!("{persisted}.recovery"));
            std::fs::write(&target, b"corrupt").unwrap();
            assert!(
                FuturesOrderReservations::load_recovery_package(
                    directory.path(),
                    &persisted,
                    &scope,
                    1,
                    at
                )
                .is_err()
            );
            assert!(
                recovered_orders
                    .persist_recovery_package(
                        directory.path(),
                        &recovered_wallet,
                        &recovered_book,
                        at
                    )
                    .is_err()
            );
            assert_eq!(std::fs::read(target).unwrap(), b"corrupt");
            let obsolete = vec![persisted.clone()];
            assert!(
                FuturesOrderReservations::prune_recovery_packages(
                    directory.path(),
                    &head,
                    &obsolete,
                    &[]
                )
                .is_err()
            );
            assert!(
                FuturesOrderReservations::prune_recovery_packages(
                    directory.path(),
                    &successor,
                    &obsolete,
                    &obsolete
                )
                .is_err()
            );
            assert!(
                FuturesOrderReservations::prune_recovery_packages(
                    directory.path(),
                    &successor,
                    &[successor.digest().to_owned()],
                    &[]
                )
                .is_err()
            );
            assert!(
                FuturesOrderReservations::prune_recovery_packages(
                    directory.path(),
                    &successor,
                    &[persisted.clone(), "../invalid".into()],
                    &[]
                )
                .is_err()
            );
            assert!(
                directory
                    .path()
                    .join(format!("{persisted}.recovery"))
                    .exists()
            );
            assert_eq!(
                FuturesOrderReservations::prune_recovery_packages(
                    directory.path(),
                    &successor,
                    &obsolete,
                    &[]
                )
                .unwrap(),
                1
            );
            assert_eq!(
                FuturesOrderReservations::prune_recovery_packages(
                    directory.path(),
                    &successor,
                    &obsolete,
                    &[]
                )
                .unwrap(),
                0
            );
            assert!(
                FuturesOrderReservations::load_recovery_head(
                    directory.path(),
                    &successor,
                    2,
                    &scope
                )
                .is_ok()
            );
        }
        partial = recovered_orders;
        wallet = recovered_wallet;
        assert_eq!(snapshot.order_reserve, money(183));
        assert_eq!(snapshot.position_initial, money(180));
        assert!(
            partial
                .execute(&mut wallet, &book, "partial", slice, 3_u64.into())
                .is_err()
        );
        assert_eq!(
            partial.collateral(&wallet, &book, 3_u64.into()).unwrap(),
            snapshot
        );
        let mut last = event(100, 4);
        last.event_id = "last".into();
        last.sequence = 2;
        last.expected_revision = 1;
        if let FinancialAction::Fill { trade_id, .. } = &mut last.action {
            *trade_id = "last-trade".into();
        }
        assert!(
            partial
                .execute(&mut wallet, &book, "partial", last.clone(), 3_u64.into())
                .is_err()
        );

        if let FinancialAction::Fill { commission, .. } = &mut last.action {
            *commission = money(3);
        }
        partial
            .execute(&mut wallet, &book, "partial", last, 3_u64.into())
            .unwrap();
        assert_eq!(wallet.balance(currency), Some(money(995).amount_nanos));
        assert_eq!(
            wallet.position("short").unwrap().quantity(),
            Decimal::from(-2)
        );
        assert!(partial.order("partial").is_none());
        assert_eq!(partial.admission_rank("partial"), None);

        // A separate short account falls below maintenance at clearing.
        // Closing it does not require the impossible additional order reserve.
        let mut stressed =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(200)])
                .unwrap();
        let mut forced = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        stressed.apply(&book, event(100, 0)).unwrap();
        let clearing = FinancialEvent {
            scope: scope.clone(),
            event_id: "clearing".into(),
            source_sha256: "a".repeat(64),
            effective_at: 4_u64.into(),
            available_at: 4_u64.into(),
            sequence: 2,
            expected_revision: 1,
            action: FinancialAction::Clearing {
                position_id: "short".into(),
                instrument,
                terms_id: "future".into(),
                price: Decimal::from(110),
            },
        };
        stressed.apply(&book, clearing).unwrap();
        assert_eq!(
            forced
                .collateral(&stressed, &book, 4_u64.into())
                .unwrap()
                .cash_status(),
            FuturesCashMarginStatus::MaintenanceDeficit
        );
        let mut exit = event(110, 1);
        exit.event_id = "forced-close".into();
        exit.effective_at = 5_u64.into();
        exit.available_at = 5_u64.into();
        exit.sequence = 3;
        exit.expected_revision = 2;

        if let FinancialAction::Fill {
            delta, trade_id, ..
        } = &mut exit.action
        {
            *delta = -Decimal::ONE;
            *trade_id = "forced-trade".into();
        }
        assert!(
            forced
                .execute_cash_liquidation(&mut stressed, &book, exit.clone(), 5_u64.into())
                .is_err()
        );
        assert_eq!(stressed.revision(), 2);

        if let FinancialAction::Fill { delta, .. } = &mut exit.action {
            *delta = Decimal::ONE;
        }
        forced
            .execute_cash_liquidation(&mut stressed, &book, exit.clone(), 5_u64.into())
            .unwrap();
        assert_eq!(stressed.balance(currency), Some(money(99).amount_nanos));
        assert_eq!(
            stressed.position("short").unwrap().quantity(),
            Decimal::ZERO
        );
        assert_eq!(
            forced
                .collateral(&stressed, &book, 5_u64.into())
                .unwrap()
                .cash_status(),
            FuturesCashMarginStatus::Funded
        );
        assert!(
            forced
                .execute_cash_liquidation(&mut stressed, &book, exit, 5_u64.into())
                .is_err()
        );

        let mut other = FuturesOrderReservations::new(scope.clone(), currency).unwrap();
        let empty =
            FinancialProjection::new(scope.clone(), CashAuthority::Calculated, vec![money(300)])
                .unwrap();
        other
            .reserve(
                &empty,
                &book,
                intent("expiring", "long", Side::Buy),
                2_u64.into(),
            )
            .unwrap();
        assert_eq!(
            other.expire(5_u64.into()).unwrap(),
            vec!["expiring".to_string()]
        );
        assert_eq!(
            other
                .collateral(&empty, &book, 5_u64.into())
                .unwrap()
                .order_reserve,
            money(0)
        );
    }
}

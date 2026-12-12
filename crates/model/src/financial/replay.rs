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

//! Versioned, deterministic replay archive. No trusted state is deserialized directly.
//!
//! A durable owner must atomically persist the bytes and independently retain the
//! digest and revision. A digest supplied by the archive itself is not evidence.

use anyhow::Context;
use serde::{Deserialize, Serialize};

use super::{
    CashAuthority, DatedTerms, ExactMoney, FinancialEvent, FinancialProjection, FinancialReceipt,
    FinancialScope, TermsBook,
};

const VERSION: u32 = 1;
const MAX_ARCHIVE_BYTES: usize = 128 * 1024 * 1024;

/// Encoded replay data and digest, for a separate durable storage owner.
#[derive(Clone, Debug)]
pub struct FinancialArchive {
    pub bytes: Vec<u8>,
    pub blake3: String,
    pub revision: u64,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Archive {
    version: u32,
    scope: FinancialScope,
    authority: CashAuthority,
    opening_cash: Vec<ExactMoney>,
    terms: Vec<DatedTerms>,
    events: Vec<(FinancialEvent, FinancialReceipt)>,
    revision: u64,
}

/// Capture admitted inputs, source identities and receipts, never mutable cached balances.
///
/// # Errors
/// Returns an error if it encounters serialization failure and archives beyond the bounded format
/// size.
pub fn capture_financial_archive(
    projection: &FinancialProjection,
    terms: &TermsBook,
) -> anyhow::Result<FinancialArchive> {
    let (scope, authority, opening_cash, events) = projection.replay_parts();
    let revision = projection.revision();
    let archive = Archive {
        version: VERSION,
        scope,
        authority,
        opening_cash,
        terms: terms.ordered_versions(),
        events,
        revision,
    };
    let bytes = serde_json::to_vec(&archive)?;
    anyhow::ensure!(
        bytes.len() <= MAX_ARCHIVE_BYTES,
        "financial archive exceeds size limit"
    );
    let blake3 = blake3::hash(&bytes).to_hex().to_string();
    Ok(FinancialArchive {
        bytes,
        blake3,
        revision,
    })
}

/// Restore by replaying every event against validated terms and comparing every receipt.
///
/// The expected scope, authority, revision and digest MUST come from an independently
/// trusted durable checkpoint. This validates bytes against that commitment; it does
/// not authenticate underlying broker/exchange source documents or prevent rollback
/// if the durable owner itself is compromised.
///
/// # Errors
/// Returns an error if it encounters changed/truncated bytes, mismatched
/// scope/authority/revision, noncanonical serialization, invalid terms, missing or repeated
/// events and divergent receipts.
pub fn restore_financial_archive(
    bytes: &[u8],
    expected_blake3: &str,
    expected_scope: &FinancialScope,
    expected_authority: CashAuthority,
    expected_revision: u64,
) -> anyhow::Result<(FinancialProjection, TermsBook)> {
    anyhow::ensure!(
        bytes.len() <= MAX_ARCHIVE_BYTES,
        "financial archive exceeds size limit"
    );
    anyhow::ensure!(
        blake3::hash(bytes).to_hex().as_str() == expected_blake3,
        "financial archive digest mismatch"
    );
    let archive: Archive = serde_json::from_slice(bytes)?;
    anyhow::ensure!(
        archive.version == VERSION
            && archive.scope == *expected_scope
            && archive.authority == expected_authority
            && archive.revision == expected_revision,
        "financial archive scope, version or revision mismatch"
    );
    anyhow::ensure!(
        u64::try_from(archive.events.len())? == archive.revision,
        "financial event count mismatch"
    );
    // Reject duplicate/ignored fields, float substitutes and alternate decimal encodings.
    anyhow::ensure!(
        serde_json::to_vec(&archive)? == bytes,
        "noncanonical financial archive"
    );
    let book = TermsBook::new(archive.terms)?;
    let mut projection =
        FinancialProjection::new(archive.scope, archive.authority, archive.opening_cash)?;
    for (index, (event, expected)) in archive.events.into_iter().enumerate() {
        let revision = u64::try_from(index)?
            .checked_add(1)
            .context("replay revision overflow")?;
        anyhow::ensure!(
            expected.revision == revision && event.expected_revision == revision - 1,
            "financial replay revision gap"
        );
        let actual = projection.apply(&book, event)?;
        anyhow::ensure!(
            actual == expected && projection.revision() == revision,
            "financial replay receipt divergence"
        );
    }
    anyhow::ensure!(
        projection.revision() == expected_revision,
        "financial replay incomplete"
    );
    Ok((projection, book))
}

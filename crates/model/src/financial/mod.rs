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

//! Exact monetary primitives and dated instrument economics.
//!
//! These are pure calculations, not authorization to change a broker balance.
//! The execution, portfolio and event-store integration is a separate boundary.

mod accrual;
mod arithmetic;
mod claims;
mod futures_clearing;
mod futures_risk;
mod position;
mod projection;
mod replay;
mod reported_bond;
mod reported_dividend;
mod reported_transfer;
mod terminal;
mod terms;
mod wire;

pub use accrual::DayCount;
pub use claims::{
    ClaimPayment, CouponAccrual, Entitlement, FinancialClaim, RightKind, TitleMovement,
};
pub use futures_clearing::{
    ClearingCheckpoint, FuturesClearingMark, FuturesClearingResult, FuturesClearingSchedule,
    FuturesClearingSession,
};
pub use futures_risk::{
    CashOrderIntent, FuturesCashMarginStatus, FuturesCollateral, FuturesOrderIntent,
    FuturesOrderReservations, FxMarginMark, RecoveryHead,
};
pub use position::{FinancialPosition, PositionEffects, PositionTreatment};
pub use projection::{
    CashAuthority, CashReason, DeferredOptionFill, DeferredPremium, FeeCorrection, FinancialAction,
    FinancialEvent, FinancialProjection, FinancialReceipt, FinancialScope, PendingBondFill,
    PremiumFunding, ReservedBondOrder,
};
pub use replay::{FinancialArchive, capture_financial_archive, restore_financial_archive};
pub use reported_bond::{ReportedBondHistory, ReportedBondTrade, ReportedBondValuation};
pub use reported_dividend::ReportedDividendIncome;
pub use reported_transfer::ReportedCashTransfers;
pub use terminal::{
    DeliveryConvention, DeliveryTarget, ExerciseAction, ExerciseStyle, OptionKind,
    PhysicalDelivery, SettlementMode, TerminalContract, TerminalSettlement,
};
pub use terms::{
    BondConsideration, DatedTerms, ExactMoney, MarginKind, MarginRates, MoneyTerms,
    PublishedBondQuote, QuantityUnit, QuoteConvention, Side, TermsBook, VariationFormula,
    variation_margin,
};
pub use wire::calculate_published_terms;

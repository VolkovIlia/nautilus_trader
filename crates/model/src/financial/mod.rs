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

//! Exact monetary primitives and dated instrument economics.
//!
//! These are pure calculations, not authorization to change a broker balance.
//! The execution, portfolio and event-store integration is a separate boundary.

pub mod bond_order_notifications;

mod accrual;
mod arithmetic;
mod claims;
mod futures_clearing;
mod futures_risk;
mod position;
mod posted_margin;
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
    FuturesClearingSession, PerpetualSettlement,
};
pub use futures_risk::{
    CashOrderIntent, FuturesCashMarginStatus, FuturesCollateral, FuturesOrderIntent,
    FuturesOrderReservations, FxMarginMark, RecoveryHead,
};
pub use position::{ClearingAmounts, FinancialPosition, PositionEffects, PositionTreatment};
pub use posted_margin::{PostedOptionCash, PostedVariationMargin};
pub use projection::{
    CashAuthority, CashReason, ClearingPosting, DeferredOptionFill, DeferredPremium, FeeCorrection,
    FinancialAction, FinancialEvent, FinancialProjection, FinancialReceipt, FinancialScope,
    PendingBondFill, PremiumFunding, ReservedBondOrder,
};
pub use replay::{FinancialArchive, capture_financial_archive, restore_financial_archive};
pub use reported_bond::{ReportedBondHistory, ReportedBondTrade, ReportedBondValuation};
pub use reported_dividend::{ReportedBondIncome, ReportedDividendIncome};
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

use crate::{enums::AccountType, events::AccountState};

// A mixed broker account may carry securities without using any margin.
// Keep cash-only statements out of leveraged or multi-wallet observations.
fn reports_cash_inventory(event: &AccountState) -> bool {
    event.is_reported
        && (event.account_type == AccountType::Cash
            || (event.account_type == AccountType::Margin
                && event.margins.is_empty()
                && matches!(event.balances.as_slice(), [wallet] if Some(wallet.currency)==event.base_currency
                && !wallet.total.is_negative()
                && wallet.locked.is_zero() && wallet.total==wallet.free)))
}

// A broker can reserve derivatives collateral in the same wallet that
// receives securities income. For that case require a matching external
// capital statement, which also verifies the complete wallet breakdown.
fn reports_security_cash(event: &AccountState) -> bool {
    reports_cash_inventory(event)
        || matches!(ReportedCashTransfers::resolve(event), Ok(Some(statement)) if statement.observed_at == event.ts_event)
}

#[cfg(test)]
mod tests {
    use nautilus_core::UUID4;

    use super::*;
    use crate::{
        identifiers::AccountId,
        types::{AccountBalance, MarginBalance, Money},
    };

    #[rstest::rstest]
    fn reported_security_cash_requires_current_funding_when_collateral_is_locked() {
        let cash = Money::from("12 RUB");
        let zero = Money::zero(cash.currency);
        let wallet = AccountBalance::new_checked(cash, cash, zero).unwrap();
        let mut event = AccountState::new(
            AccountId::from("TEST-1"),
            AccountType::Margin,
            vec![wallet],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(cash.currency),
        );
        assert!(!reports_security_cash(&event));
        let value = ReportedCashTransfers::encode(&event, 12_000_000_000).unwrap();
        event.info = Some(nautilus_core::Params::new(
            [(ReportedCashTransfers::KEY.to_owned(), value)].into(),
        ));
        assert!(reports_security_cash(&event));
        event.ts_event = 2.into();
        assert!(!reports_security_cash(&event));
        event.ts_event = 1.into();
        event.balances.push(wallet);
        assert!(!reports_security_cash(&event));
        event.balances.pop();
        event
            .margins
            .push(MarginBalance::new_checked(cash, zero, None).unwrap());
        assert!(!reports_security_cash(&event));
    }

    #[rstest::rstest]
    fn reported_margin_cash_requires_one_free_base_wallet() {
        let cash = Money::from("12 RUB");
        let zero = Money::zero(cash.currency);
        let wallet = AccountBalance::new_checked(cash, zero, cash).unwrap();
        let mut event = AccountState::new(
            AccountId::from("TEST-1"),
            AccountType::Margin,
            vec![wallet],
            vec![],
            true,
            UUID4::new(),
            1.into(),
            1.into(),
            Some(cash.currency),
        );
        assert!(ReportedCashTransfers::encode(&event, 12_000_000_000).is_ok());
        event
            .margins
            .push(MarginBalance::new_checked(cash, zero, None).unwrap());
        assert!(!reports_cash_inventory(&event));
        event.margins.clear();
        event.balances.push(wallet);
        assert!(!reports_cash_inventory(&event));
        event.balances = vec![AccountBalance::new_checked(cash, cash, zero).unwrap()];
        assert!(!reports_cash_inventory(&event));
        event.balances = vec![wallet];
        event.is_reported = false;
        assert!(!reports_cash_inventory(&event));
    }
}

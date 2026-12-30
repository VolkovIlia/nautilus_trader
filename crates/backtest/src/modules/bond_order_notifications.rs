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

//! Replayable native order notifications for the dedicated bond financial lane.
//! These are observations only. Do not send the contained events to the generic
//! execution engine: it treats `OrderFilled` as an immediate monetary fill.

pub use nautilus_model::financial::bond_order_notifications::{
    BondOrderNotification, native_venue_order_id, reconstruct,
};

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;
    use nautilus_model::{
        events::OrderEventAny,
        financial::{
            CashAuthority, DatedTerms, ExactMoney, FinancialAction, FinancialEvent,
            FinancialProjection, FinancialScope, MarginRates, MoneyTerms, PublishedBondQuote,
            QuoteConvention, TermsBook,
        },
        identifiers::{
            AccountId, ClientId, ClientOrderId, InstrumentId, PositionId, StrategyId, Symbol,
            TraderId,
        },
        instruments::Bond,
        types::Quantity,
    };
    use rust_decimal::Decimal;

    use super::*;

    #[rstest::rstest]
    fn moex_cash_schedule_native_bond_notifications_are_committed_replay_observations() {
        let currency = "RUB".parse().unwrap();
        let instrument: InstrumentId = "OFZ.MOEX".parse().unwrap();
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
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
                price_increment: Decimal::new(1, 2),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(800),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        }])
        .unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            1_u64.into(),
            1_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let account = AccountId::from("MOEX-001");
        let scope = FinancialScope {
            dataset: "fixture".into(),
            environment: "backtest".into(),
            account: account.to_string(),
        };
        let trader = TraderId::from("TRADER-001");
        let strategy = StrategyId::from("STRATEGY-001");
        let client: Option<ClientId> = None;
        let key = |n: &str| {
            serde_json::to_string(&(trader, strategy, client, instrument, ClientOrderId::from(n)))
                .unwrap()
        };
        let pos = |n: &str| {
            serde_json::to_string(&(trader, strategy, client, instrument, PositionId::from(n)))
                .unwrap()
        };
        let fee = ExactMoney {
            currency,
            amount_nanos: 1_000_000_000,
        };
        let quote = PublishedBondQuote {
            instrument,
            terms_id: "bond".into(),
            trade_at: 2_u64.into(),
            settlement_at: 6_u64.into(),
            available_at: 2_u64.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::from(99),
            accrued_per_bond: Decimal::new(1234, 2),
        };
        let mut projection = FinancialProjection::new(
            scope.clone(),
            CashAuthority::Calculated,
            vec![ExactMoney {
                currency,
                amount_nanos: 3_000_000_000_000,
            }],
        )
        .unwrap();
        let event = |id: &str, rev: u64, at: u64, action: FinancialAction| FinancialEvent {
            scope: scope.clone(),
            event_id: id.into(),
            source_sha256: "c".repeat(64),
            effective_at: UnixNanos::from(at),
            available_at: UnixNanos::from(at),
            sequence: rev + 1,
            expected_revision: rev,
            action,
        };

        for (i, n) in ["fill", "cancel", "expire"].iter().enumerate() {
            projection
                .apply(
                    &book,
                    event(
                        &format!("bond-command:{n}"),
                        i as u64,
                        2,
                        FinancialAction::ReserveBondOrder {
                            order_id: key(n),
                            position_id: pos(n),
                            bond: bond.clone(),
                            limit: quote.clone(),
                            delta: Decimal::ONE,
                            fee_bound: fee,
                            expires_at: Some(5_u64.into()),
                        },
                    ),
                )
                .unwrap();
        }
        let fill = FinancialAction::ExecuteReservedBondOrder {
            order_id: key("fill"),
            trade_id: "trade-1".into(),
            quote: PublishedBondQuote {
                trade_at: 3_u64.into(),
                available_at: 3_u64.into(),
                clean_percent: Decimal::from(98),
                ..quote
            },
            commission: fee,
        };
        assert!(
            projection
                .apply(&book, event("stale", 0, 3, fill.clone()))
                .is_err()
        );
        projection
            .apply(&book, event("execution", 3, 3, fill))
            .unwrap();
        projection
            .apply(
                &book,
                event(
                    "cancellation",
                    4,
                    4,
                    FinancialAction::CancelBondOrder {
                        order_id: key("cancel"),
                    },
                ),
            )
            .unwrap();
        projection
            .advance_bond_deadline(&book, 5_u64.into())
            .unwrap();
        let observed = reconstruct(&projection, &book, account, 0).unwrap();
        assert_eq!(observed.len(), 6);
        // Legacy ledger keys do not identify native commands.
        assert!(observed.iter().all(|n| n.event.causation_id().is_none()));
        assert!(matches!(observed[0].event, OrderEventAny::Accepted(_)));
        let OrderEventAny::Filled(fill) = &observed[3].event else {
            panic!("missing fill");
        };
        assert_eq!(fill.last_px.as_decimal(), Decimal::from(98));
        assert_eq!(fill.last_qty, Quantity::from(1));
        assert_eq!(
            observed[3].dirty_consideration.unwrap().amount_nanos,
            796_340_000_000
        );
        assert_eq!(
            observed[3].quote.as_ref().unwrap().settlement_at,
            UnixNanos::from(6_u64)
        );
        assert!(matches!(observed[4].event, OrderEventAny::Canceled(_)));
        assert!(matches!(observed[5].event, OrderEventAny::Expired(_)));
        assert_eq!(
            reconstruct(&projection, &book, account, 3).unwrap(),
            observed[3..]
        );
        assert_eq!(projection.balance(currency), Some(3_000_000_000_000));
        projection
            .advance_bond_deadline(&book, 6_u64.into())
            .unwrap();
        assert_eq!(projection.balance(currency), Some(2_202_660_000_000));
        assert_eq!(
            reconstruct(&projection, &book, account, 0).unwrap(),
            observed
        );
        let archive =
            nautilus_model::financial::capture_financial_archive(&projection, &book).unwrap();
        let (restored, restored_book) = nautilus_model::financial::restore_financial_archive(
            &archive.bytes,
            &archive.blake3,
            &scope,
            CashAuthority::Calculated,
            projection.revision(),
        )
        .unwrap();
        assert_eq!(
            reconstruct(&restored, &restored_book, account, 0).unwrap(),
            observed
        );
    }
}

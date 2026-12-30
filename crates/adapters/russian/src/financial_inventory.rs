//! Materialized private account inventory for the narrow unencumbered RUB
//! cash policy. Incremental position messages update only explicit rows;
//! missing rows do not erase previous observations. Portfolio is independent.
use std::collections::{HashMap, HashSet};

use anyhow::Context;
use nautilus_model::{financial::ExactMoney, types::Currency};
use rust_decimal::Decimal;

use crate::{
    accounts::AccountObservation,
    financial_stream::{FinancialPayload, HoldingKind, StreamHolding, StreamWallet},
};

#[derive(Clone, Debug)]
pub(crate) struct PositionInventory {
    money: HashMap<Currency, ExactMoney>,
    blocked: HashMap<Currency, ExactMoney>,
    holdings: HashMap<String, StreamHolding>,
}
impl PositionInventory {
    pub(crate) fn initial(payload: &FinancialPayload) -> anyhow::Result<Self> {
        let FinancialPayload::Initial {
            money,
            blocked,
            holdings,
            loading,
        } = payload
        else {
            anyhow::bail!("initial private positions required");
        };
        anyhow::ensure!(!loading, "private position limits still loading");
        let result = Self {
            money: money.iter().map(|m| (m.currency, *m)).collect(),
            blocked: blocked.iter().map(|m| (m.currency, *m)).collect(),
            holdings: holdings
                .iter()
                .map(|h| (h.instrument.clone(), h.clone()))
                .collect(),
        };
        anyhow::ensure!(
            result.money.len() == money.len()
                && result.blocked.len() == blocked.len()
                && result.holdings.len() == holdings.len(),
            "duplicate initial inventory identity"
        );
        result.validate_identity()?;
        Ok(result)
    }
    fn validate_identity(&self) -> anyhow::Result<()> {
        let mut positions = HashSet::new();
        anyhow::ensure!(
            self.holdings
                .values()
                .all(|row| positions.insert(&row.position)),
            "duplicate private position identity"
        );
        Ok(())
    }
    pub(crate) fn updated(
        &self,
        wallets: &[StreamWallet],
        holdings: &[StreamHolding],
    ) -> anyhow::Result<Self> {
        let mut result = self.clone();

        for w in wallets {
            anyhow::ensure!(
                w.available.currency == w.blocked.currency,
                "wallet currency mismatch"
            );
            result.money.insert(w.available.currency, w.available);
            result.blocked.insert(w.blocked.currency, w.blocked);
        }

        for h in holdings {
            if let Some(old) = result.holdings.get(&h.instrument) {
                anyhow::ensure!(
                    old.position == h.position
                        && old.kind == h.kind
                        && old.instrument_type == h.instrument_type,
                    "private holding identity changed"
                );
            }
            result.holdings.insert(h.instrument.clone(), h.clone());
        }
        result.validate_identity()?;
        Ok(result)
    }
    pub(crate) fn verify(
        &self,
        rest: &AccountObservation,
        portfolio: &FinancialPayload,
    ) -> anyhow::Result<()> {
        self.verify_components(rest, portfolio, false)
    }

    /// Read-only recovery may compare reserved units and monetary components
    /// without treating them as spendable balances or authorizing submissions.
    pub(crate) fn verify_recovery(
        &self,
        rest: &AccountObservation,
        portfolio: &FinancialPayload,
    ) -> anyhow::Result<()> {
        self.verify_components(rest, portfolio, true)
    }

    fn verify_components(
        &self,
        rest: &AccountObservation,
        portfolio: &FinancialPayload,
        allow_order_blocks: bool,
    ) -> anyhow::Result<()> {
        self.verify_position_components(rest, allow_order_blocks)?;
        self.verify_portfolio_components(rest, portfolio, allow_order_blocks)
    }

    pub(crate) fn verify_positions(&self, rest: &AccountObservation) -> anyhow::Result<()> {
        self.verify_position_components(rest, false)
    }

    pub(crate) fn verify_recovery_positions(
        &self,
        rest: &AccountObservation,
    ) -> anyhow::Result<()> {
        self.verify_position_components(rest, true)
    }

    fn verify_position_components(
        &self,
        rest: &AccountObservation,
        allow_order_blocks: bool,
    ) -> anyhow::Result<()> {
        let (free, locked) = rest.recovery_cash_components()?;
        anyhow::ensure!(
            self.money.len() == 1 && self.money.get(&free.currency) == Some(&free),
            "private and REST cash inventories disagree"
        );
        anyhow::ensure!(
            self.blocked
                .keys()
                .all(|currency| *currency == free.currency)
                && self
                    .blocked
                    .get(&free.currency)
                    .map_or(0, |m| m.amount_nanos)
                    == locked,
            "private and REST blocked cash differ"
        );
        anyhow::ensure!(
            allow_order_blocks || locked == 0,
            "private monetary encumbrance"
        );
        let rest_rows: HashMap<_, _> = rest.holdings.iter().map(|h| (h.uid.as_str(), h)).collect();
        for h in self.holdings.values() {
            anyhow::ensure!(
                h.kind == HoldingKind::Security
                    && matches!(h.instrument_type.as_str(), "share" | "etf" | "bond")
                    && !h.exchange_blocked
                    && h.blocked >= 0
                    && (allow_order_blocks || h.blocked == 0)
                    && h.balance >= 0,
                "unsupported private holding"
            );
            let quantity = h
                .balance
                .checked_add(h.blocked)
                .context("private holding quantity overflow")?;

            if let Some(row) = rest_rows.get(h.instrument.as_str()) {
                anyhow::ensure!(
                    row.position_uid == h.position
                        && row.unblocked == h.balance
                        && row.blocked == h.blocked
                        && row.quantity == quantity,
                    "private and REST holding differ"
                );
            } else {
                anyhow::ensure!(quantity == 0, "nonzero private holding absent from REST");
            }
        }

        for row in &rest.holdings {
            anyhow::ensure!(
                row.quantity == 0 || self.holdings.contains_key(&row.uid),
                "nonzero REST holding absent from private inventory"
            );
        }
        Ok(())
    }

    fn verify_portfolio_components(
        &self,
        rest: &AccountObservation,
        portfolio: &FinancialPayload,
        allow_order_blocks: bool,
    ) -> anyhow::Result<()> {
        let rest_rows: HashMap<_, _> = rest.holdings.iter().map(|h| (h.uid.as_str(), h)).collect();
        let FinancialPayload::Portfolio {
            rows,
            virtual_count,
            ..
        } = portfolio
        else {
            anyhow::bail!("private portfolio observation required");
        };
        anyhow::ensure!(
            *virtual_count == 0,
            "virtual portfolio positions unsupported"
        );
        let mut seen = HashSet::new();

        for row in rows {
            let blocked_units = row.blocked_lots_nanos.unwrap_or(0);
            anyhow::ensure!(
                !row.blocked
                    && blocked_units >= 0
                    && (allow_order_blocks || blocked_units == 0)
                    && row.quantity_nanos >= 0
                    && seen.insert(row.instrument.as_str()),
                "blocked or invalid private portfolio row"
            );

            if row.instrument_type == "currency" {
                let [expected] = rest.currency_rows.as_slice() else {
                    anyhow::bail!("unknown private portfolio currency");
                };
                anyhow::ensure!(
                    expected.uid == row.instrument
                        && expected.position_uid == row.position
                        && expected.quantity
                            == Decimal::try_from_i128_with_scale(row.quantity_nanos, 9)?
                        && rest
                            .portfolio_rub
                            .as_ref()
                            .is_some_and(|(_, reserved)| *reserved == blocked_units),
                    "private RUB portfolio identity, quantity or reserve differs"
                );
            } else {
                anyhow::ensure!(
                    rest.portfolio_rub
                        .as_ref()
                        .is_none_or(|(uid, _)| *uid != row.instrument),
                    "private portfolio currency reported as security"
                );
                anyhow::ensure!(
                    matches!(row.instrument_type.as_str(), "share" | "etf" | "bond"),
                    "unsupported private portfolio family"
                );

                if let Some(expected) = rest_rows.get(row.instrument.as_str()) {
                    anyhow::ensure!(
                        expected.position_uid == row.position
                            && i128::from(expected.quantity) * 1_000_000_000 == row.quantity_nanos
                            && i128::from(expected.blocked) * 1_000_000_000 == blocked_units,
                        "private portfolio and REST quantity or blocked units differ"
                    );

                    if let Some(holding) = self.holdings.get(&row.instrument) {
                        anyhow::ensure!(
                            holding.instrument_type == row.instrument_type,
                            "private portfolio holding family differs"
                        );
                    }
                } else {
                    anyhow::ensure!(
                        row.quantity_nanos == 0 && blocked_units == 0,
                        "unknown nonzero private portfolio holding"
                    );
                }
            }
        }
        anyhow::ensure!(
            rest.holdings
                .iter()
                .all(|h| h.quantity == 0 || seen.contains(h.uid.as_str()))
                && rest
                    .currency_rows
                    .iter()
                    .all(|r| seen.contains(r.uid.as_str())),
            "private portfolio coverage incomplete"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_core::UnixNanos;

    use super::*;
    use crate::{
        accounts::{Holding, ObservationWindow},
        financial_stream::StreamPortfolioRow,
    };
    fn rub_inventory(locked: i64) -> AccountObservation {
        let window = ObservationWindow {
            started_at: 1_u64.into(),
            received_at: 2_u64.into(),
        };
        let fraction = if locked == 0 { 0 } else { 250_000_000 };
        crate::accounts::decode(
            "a",
            serde_json::json!({
                "accountId":"a","money":[{"currency":"rub","units":125-locked,"nano":250_000_000-fraction}],
                "blocked":[{"currency":"rub","units":locked,"nano":fraction}]
            }),
            serde_json::json!({"accountId":"a","positions":[{
                "instrumentType":"currency","instrumentUid":"rub-uid","positionUid":"rub-pos",
                "ticker":"RUB000UTSTOM","quantity":{"units":"125","nano":250_000_000},
                "blockedLots":{"units":locked,"nano":fraction}
            }]}),
            &[],
            (window, window),
        )
        .unwrap()
    }

    fn rub_row() -> StreamPortfolioRow {
        StreamPortfolioRow {
            instrument: "rub-uid".into(),
            position: "rub-pos".into(),
            instrument_type: "currency".into(),
            quantity_nanos: 125_250_000_000,
            blocked: false,
            blocked_lots_nanos: Some(25_250_000_000),
        }
    }

    #[rstest::rstest]
    #[case("unreported")]
    #[case("rounded")]
    #[case("quantity")]
    #[case("uid")]
    #[case("position")]
    #[case("exchange")]
    #[case("security")]
    #[case("wallet")]
    fn private_rub_recovery_rejects_conflicting_reserves(#[case] fault: &str) {
        let rest = rub_inventory(25);
        let mut row = rub_row();
        let mut blocked = rest.blocked_money.clone();

        match fault {
            "unreported" => row.blocked_lots_nanos = None,
            "rounded" => row.blocked_lots_nanos = Some(25_249_999_999),
            "quantity" => row.quantity_nanos += 1,
            "uid" => row.instrument = "other".into(),
            "position" => row.position = "foreign".into(),
            "exchange" => row.blocked = true,
            "security" => {
                row.instrument_type = "share".into();
                row.quantity_nanos = 0;
                row.blocked_lots_nanos = None;
            }
            "wallet" => blocked[0].amount_nanos += 1,
            _ => unreachable!(),
        }
        let inventory = PositionInventory::initial(&FinancialPayload::Initial {
            money: rest.money.clone(),
            blocked,
            holdings: vec![],
            loading: false,
        })
        .unwrap();
        let portfolio = FinancialPayload::Portfolio {
            rows: vec![row],
            total: None,
            virtual_count: 0,
        };
        assert!(inventory.verify_recovery(&rest, &portfolio).is_err());
    }

    #[rstest::rstest]
    fn private_rub_recovery_preserves_reserves_across_replay_and_release() {
        use nautilus_core::UUID4;

        use crate::{
            financial_stream::FinancialObservation,
            order_journal::{FinancialSource, OrderJournal},
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wallet.jsonl");
        let positions = UUID4::new();
        let portfolio = UUID4::new();
        let source = FinancialSource::Private(positions, portfolio);
        let rest = rub_inventory(25);
        let mut journal = OrderJournal::create(&path, "a").unwrap();
        let initial = FinancialObservation {
            session: positions,
            ordinal: 2,
            stream_id: "positions".into(),
            account: "a".into(),
            received_at: 10_u64.into(),
            payload: FinancialPayload::Initial {
                money: rest.money.clone(),
                blocked: rest.blocked_money.clone(),
                holdings: vec![],
                loading: false,
            },
        };
        let snapshot = FinancialObservation {
            session: portfolio,
            stream_id: "portfolio".into(),
            payload: FinancialPayload::Portfolio {
                rows: vec![rub_row()],
                total: None,
                virtual_count: 0,
            },
            ..initial.clone()
        };
        journal.observe_financial(initial.clone()).unwrap();
        journal.observe_financial(snapshot.clone()).unwrap();
        drop(journal);

        let mut journal = OrderJournal::reopen(&path, "a").unwrap();
        source.verify_inventory(&journal, &rest, true).unwrap();
        assert!(source.verify_inventory(&journal, &rest, false).is_err());
        assert!(
            source
                .verify_inventory(&journal, &rub_inventory(24), true)
                .is_err()
        );
        let balance = rest.recovery_cash_balance(125_250_000_000).unwrap();
        assert_eq!(balance.free.as_decimal(), Decimal::from(100));
        assert_eq!(balance.locked.as_decimal(), Decimal::new(2525, 2));

        let released = rub_inventory(0);
        journal
            .observe_financial(FinancialObservation {
                ordinal: 3,
                received_at: 12_u64.into(),
                payload: FinancialPayload::Update {
                    wallets: vec![StreamWallet {
                        available: released.money[0],
                        blocked: ExactMoney {
                            currency: Currency::RUB(),
                            amount_nanos: 0,
                        },
                    }],
                    holdings: vec![],
                    effective_at: 11_u64.into(),
                },
                ..initial
            })
            .unwrap();
        assert!(source.verify_inventory(&journal, &released, true).is_err());
        journal
            .observe_financial(FinancialObservation {
                ordinal: 3,
                received_at: 13_u64.into(),
                payload: FinancialPayload::Portfolio {
                    rows: vec![StreamPortfolioRow {
                        blocked_lots_nanos: None,
                        ..rub_row()
                    }],
                    total: None,
                    virtual_count: 0,
                },
                ..snapshot
            })
            .unwrap();
        source.verify_inventory(&journal, &released, false).unwrap();
    }

    #[rstest::rstest]
    #[case::share("share")]
    #[case::bond("bond")]
    fn recovery_checks_blocked_units_and_cash_but_admission_remains_strict(#[case] family: &str) {
        let rub: Currency = "RUB".parse().unwrap();
        let cash = ExactMoney {
            currency: rub,
            amount_nanos: 100_000_000_000,
        };
        let blocked = ExactMoney {
            currency: rub,
            amount_nanos: 25_000_000_000,
        };
        let holding = StreamHolding {
            kind: HoldingKind::Security,
            instrument: "uid".into(),
            position: "pos".into(),
            instrument_type: family.into(),
            balance: 7,
            blocked: 3,
            exchange_blocked: false,
        };
        let initial = FinancialPayload::Initial {
            money: vec![cash],
            blocked: vec![blocked],
            holdings: vec![holding],
            loading: false,
        };
        let inventory = PositionInventory::initial(&initial).unwrap();
        let window = ObservationWindow {
            started_at: 1_u64.into(),
            received_at: 2_u64.into(),
        };
        let mut rest = AccountObservation {
            account: "a".into(),
            positions_window: window,
            portfolio_window: window,
            holdings: vec![Holding {
                instrument: "TEST.MOEX".parse().unwrap(),
                uid: "uid".into(),
                position_uid: "pos".into(),
                terms_id: "t".into(),
                unblocked: 7,
                blocked: 3,
                quantity: 10,
            }],
            money: vec![cash],
            blocked_money: vec![blocked],
            currency_rows: vec![],
            portfolio_rub: None,
            reported_cash_exposure_rub_nanos: None,
            bond_exposure_adjustment: Some(0),
            reported_daily_yield_rub_nanos: None,
            reported_portfolio_value: None,
            reported_averages: std::collections::HashMap::new(),
            bond_marks: std::collections::HashMap::new(),
            futures_margin: None,
        };
        let mut portfolio = FinancialPayload::Portfolio {
            rows: vec![StreamPortfolioRow {
                instrument: "uid".into(),
                position: "pos".into(),
                instrument_type: family.into(),
                quantity_nanos: 10_000_000_000,
                blocked: false,
                blocked_lots_nanos: Some(3_000_000_000),
            }],
            total: None,
            virtual_count: 0,
        };
        assert!(inventory.verify_recovery(&rest, &portfolio).is_ok());
        assert!(inventory.verify(&rest, &portfolio).is_err());
        assert!(inventory.verify_positions(&rest).is_err());
        assert!(inventory.verify_recovery_positions(&rest).is_ok());
        rest.blocked_money.clear();
        assert!(inventory.verify_recovery(&rest, &portfolio).is_err());
        assert!(inventory.verify_recovery_positions(&rest).is_err());
        rest.blocked_money.push(blocked);

        if let FinancialPayload::Portfolio { rows, .. } = &mut portfolio {
            rows[0].blocked_lots_nanos = Some(2_000_000_000);
        }
        assert!(inventory.verify_recovery(&rest, &portfolio).is_err());
    }

    #[rstest::rstest]
    fn updates_preserve_omitted_rows_and_detect_cash_and_quantity_drift() {
        let rub: Currency = "RUB".parse().unwrap();
        let cash = ExactMoney {
            currency: rub,
            amount_nanos: 100_000_000_000,
        };
        let zero = ExactMoney {
            currency: rub,
            amount_nanos: 0,
        };
        let holding = StreamHolding {
            kind: HoldingKind::Security,
            instrument: "uid".into(),
            position: "pos".into(),
            instrument_type: "share".into(),
            balance: 10,
            blocked: 0,
            exchange_blocked: false,
        };
        let initial = FinancialPayload::Initial {
            money: vec![cash],
            blocked: vec![],
            holdings: vec![holding.clone()],
            loading: false,
        };
        let inventory = PositionInventory::initial(&initial).unwrap();
        let window = ObservationWindow {
            started_at: UnixNanos::from(1),
            received_at: UnixNanos::from(2),
        };
        let rest = AccountObservation {
            account: "a".into(),
            positions_window: window,
            portfolio_window: window,
            holdings: vec![Holding {
                instrument: "TEST.MOEX".parse().unwrap(),
                uid: "uid".into(),
                position_uid: "pos".into(),
                terms_id: "t".into(),
                unblocked: 10,
                blocked: 0,
                quantity: 10,
            }],
            money: vec![cash],
            blocked_money: vec![],
            currency_rows: vec![],
            portfolio_rub: None,
            reported_cash_exposure_rub_nanos: None,
            bond_exposure_adjustment: Some(0),
            reported_daily_yield_rub_nanos: None,
            reported_portfolio_value: None,
            reported_averages: std::collections::HashMap::new(),
            bond_marks: std::collections::HashMap::new(),
            futures_margin: None,
        };
        let portfolio = FinancialPayload::Portfolio {
            rows: vec![StreamPortfolioRow {
                instrument: "uid".into(),
                position: "pos".into(),
                instrument_type: "share".into(),
                quantity_nanos: 10_000_000_000,
                blocked: false,
                blocked_lots_nanos: None,
            }],
            total: None,
            virtual_count: 0,
        };
        assert!(inventory.verify(&rest, &portfolio).is_ok());
        assert!(inventory.verify_positions(&rest).is_ok());
        let updated = inventory
            .updated(
                &[StreamWallet {
                    available: cash,
                    blocked: zero,
                }],
                &[],
            )
            .unwrap();
        assert!(updated.verify(&rest, &portfolio).is_ok());
        let wrong = updated
            .updated(
                &[],
                &[StreamHolding {
                    balance: 11,
                    ..holding
                }],
            )
            .unwrap();
        assert!(wrong.verify(&rest, &portfolio).is_err());
        assert!(wrong.verify_positions(&rest).is_err());
        let wrong = updated
            .updated(
                &[StreamWallet {
                    available: zero,
                    blocked: zero,
                }],
                &[],
            )
            .unwrap();
        assert!(wrong.verify(&rest, &portfolio).is_err());
    }
}

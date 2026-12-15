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
        let rest_money: HashMap<_, _> = rest.money.iter().map(|m| (m.currency, *m)).collect();
        anyhow::ensure!(
            rest_money.len() == 1 && self.money == rest_money,
            "private and REST cash inventories disagree"
        );
        let rest_blocked: HashMap<_, _> = rest
            .blocked_money
            .iter()
            .map(|m| (m.currency, m.amount_nanos))
            .collect();
        anyhow::ensure!(
            rest_blocked.len() == rest.blocked_money.len()
                && rest_blocked
                    .iter()
                    .all(|(currency, amount)| rest_money.contains_key(currency) && *amount >= 0)
                && self
                    .blocked
                    .values()
                    .all(|m| rest_money.contains_key(&m.currency) && m.amount_nanos >= 0),
            "invalid monetary encumbrance or unknown wallet"
        );

        for currency in rest_money.keys() {
            let private = self.blocked.get(currency).map_or(0, |m| m.amount_nanos);
            let reported = rest_blocked.get(currency).copied().unwrap_or(0);
            anyhow::ensure!(private == reported, "private and REST blocked cash differ");
            anyhow::ensure!(
                allow_order_blocks || private == 0,
                "private monetary encumbrance"
            );
        }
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
        let currencies: HashMap<_, _> = rest
            .currency_rows
            .iter()
            .map(|r| (r.uid.as_str(), r))
            .collect();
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
                anyhow::ensure!(blocked_units == 0, "blocked private portfolio currency row");
                let expected = currencies
                    .get(row.instrument.as_str())
                    .context("unknown private portfolio currency")?;
                anyhow::ensure!(
                    expected.position_uid == row.position
                        && expected.quantity
                            == Decimal::try_from_i128_with_scale(row.quantity_nanos, 9)?,
                    "private currency quantity differs"
                );
            } else {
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
            reported_cash_exposure_rub_nanos: None,
            reported_portfolio_value: None,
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
            reported_cash_exposure_rub_nanos: None,
            reported_portfolio_value: None,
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

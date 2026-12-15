//! Broker-reported, one-instrument sandbox account reconciliation.

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    sync::Arc,
};

use anyhow::Context;
use nautilus_core::{Params, UUID4, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    enums::{AccountType, OrderSide},
    events::AccountState,
    financial::TermsBook,
    identifiers::{AccountId, InstrumentId},
    reports::{
        ExecutionFillFact, FillCommission, FillReport, OrderStatusReport,
        mass_status::OptionDelivery,
    },
    types::{AccountBalance, Currency, Money},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    accounts::{AccountObservation, FuturesMarginObservation},
    execution::SandboxOrderClient,
    lifecycle::{self, ACCOUNT_EVIDENCE},
    provider::{InstrumentFamily, VerifiedInstrument},
    reports::{self, SandboxSettlement},
    tbank::TBankClient,
};

pub(crate) struct ClassCut {
    pub orders: Vec<OrderStatusReport>,
    pub facts: Vec<ExecutionFillFact>,
    pub units: Decimal,
    pub balances: Vec<AccountBalance>,
    pub at: UnixNanos,
    pub delivery: Option<OptionDelivery>,
    evidence: BTreeMap<String, Value>,
    futures_margin: Option<FuturesMarginObservation>,
}

impl ClassCut {
    pub(crate) fn account_state(&self, account: AccountId, scope: &ClassScope) -> AccountState {
        let mut info = Vec::new();
        if !self.evidence.is_empty() {
            info.push((ACCOUNT_EVIDENCE.to_owned(), json!(self.evidence)));
        }

        if let Some(margin) = &self.futures_margin {
            info.push((
                "tbank.futures_margin.v1".to_owned(),
                json!({
                    "account_indicative_nanos": margin.account_indicative.map(|value| value.to_string()),
                    "account_scheduled_nanos": margin.account_scheduled.map(|value| value.to_string()),
                    "position_indicative_nanos": margin.position_indicative.map(|value| value.to_string()),
                    "position_scheduled_nanos": margin.position_scheduled.map(|value| value.to_string()),
                }),
            ));
        }
        AccountState::new(
            account,
            scope.account_type(),
            self.balances.clone(),
            vec![],
            true,
            UUID4::new(),
            self.at,
            self.at,
            scope.base_currency(),
        )
        .with_info((!info.is_empty()).then(|| Params::new(info.into_iter().collect())))
    }

    pub(crate) fn verify_evidence(&self, retained: &AccountState) -> anyhow::Result<()> {
        let Some(prior) = retained
            .info
            .as_ref()
            .and_then(|info| info.get(ACCOUNT_EVIDENCE))
        else {
            return Ok(());
        };
        let prior = prior
            .as_object()
            .context("invalid retained T-Bank lifecycle evidence")?;
        anyhow::ensure!(
            prior
                .iter()
                .all(|(id, evidence)| self.evidence.get(id) == Some(evidence)),
            "retained T-Bank lifecycle operation changed or disappeared"
        );
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ClassScope {
    pub verified: VerifiedInstrument,
    pub book: Arc<TermsBook>,
    pub asset_wallet: Option<Currency>,
    pub max_age_ns: u64,
    pub max_pages: usize,
}

impl ClassScope {
    pub(crate) fn instrument(&self) -> InstrumentId {
        self.verified.manifest.mapping.instrument
    }

    pub(crate) fn account_type(&self) -> AccountType {
        if self.verified.manifest.family == InstrumentFamily::Future {
            AccountType::Margin
        } else {
            AccountType::Cash
        }
    }

    pub(crate) fn base_currency(&self) -> Option<Currency> {
        self.asset_wallet.is_none().then_some(Currency::RUB())
    }

    pub(crate) async fn reconcile(
        &self,
        client: &TBankClient,
        owner: &mut SandboxOrderClient,
        account: AccountId,
    ) -> anyhow::Result<ClassCut> {
        owner.journal().require_consistent_executions()?;
        let verified = std::slice::from_ref(&self.verified);
        anyhow::ensure!(
            owner.active_requests().await?.is_empty(),
            "class reconciliation requires no active broker order"
        );
        let before = owner.account_observation(verified).await?;
        let baseline = owner
            .journal()
            .rest_spot_baseline()
            .context("missing class opening history")?;
        anyhow::ensure!(
            baseline.positions.is_empty() && baseline.executions.is_empty(),
            "class opening history must be flat"
        );
        let opened_at = baseline.opened_at;
        let initial_cash = baseline.cash_nanos;
        let baseline_at = baseline.as_of;
        let requests = owner.journal().requests();
        let mut orders = Vec::new();
        let mut executions = Vec::new();
        let mut operations = BTreeMap::new();
        let operations_at = clock();

        for row in crate::reconciliation::account_operations(
            client,
            owner.journal().account(),
            opened_at,
            operations_at,
            self.max_pages,
        )
        .await?
        {
            let id = row
                .get("id")
                .and_then(Value::as_str)
                .context("missing broker operation ID")?;
            anyhow::ensure!(
                !id.is_empty() && row["brokerAccountId"] == owner.journal().account(),
                "operation account mismatch"
            );
            anyhow::ensure!(
                operations.insert(id.to_owned(), row).is_none(),
                "duplicate account operation"
            );
        }
        let mut matched_ids = HashSet::new();

        for request in requests {
            let observation = owner.recover(request).await?;
            let order = owner
                .journal()
                .order(request)
                .context("missing scoped order intent")?;
            anyhow::ensure!(
                order.instrument() == self.instrument() && observation.status.is_terminal(),
                "scoped class order is active or belongs to another instrument"
            );
            orders.push(reports::order_report(account, order, &observation)?);
            if observation.lots_executed == 0 {
                continue;
            }
            let id = &observation.venue_order_id;
            anyhow::ensure!(
                matched_ids.insert(id.clone()),
                "duplicate executed order ID"
            );
            let operation = operations
                .get(id)
                .context("executed class operation not yet available")?;
            let fee_debits: Vec<_> = operations
                .iter()
                .filter(|(_, row)| {
                    row["parentOperationId"] == id.as_str()
                        && row["type"] == "OPERATION_TYPE_BROKER_FEE"
                })
                .collect();
            anyhow::ensure!(fee_debits.len() <= 1, "duplicate class fee debit");
            let debit = fee_debits.first().map(|(id, row)| {
                matched_ids.insert((*id).clone());
                *row
            });
            let terms =
                self.book
                    .resolve(order.instrument(), order.prepared_at(), order.prepared_at())?;
            let settlement = reports::sandbox_settlement(
                account,
                order,
                &observation,
                &self.verified,
                terms,
                operation.clone(),
                debit,
            )?;
            executions.push(settlement);
        }
        let mut posted_cash = 0_i128;
        let mut deposit_cash = Decimal::ZERO;
        let mut evidence = BTreeMap::new();
        let mut delivery = None;

        for (id, row) in &operations {
            if matched_ids.contains(id) {
                continue;
            }

            if row["type"] == "OPERATION_TYPE_INPUT" {
                let amount = crate::live_instruments::money(&row["payment"], Currency::RUB())?;
                anyhow::ensure!(
                    row["state"] == "OPERATION_STATE_EXECUTED"
                        && lifecycle::timestamp(&row["date"])? <= baseline_at
                        && amount > Decimal::ZERO,
                    "invalid opening deposit"
                );
                deposit_cash = deposit_cash
                    .checked_add(amount)
                    .context("class deposit overflow")?;
            } else {
                let posting = lifecycle::posting(
                    &self.verified,
                    row,
                    owner.journal().account(),
                    baseline_at,
                    operations_at,
                )?;
                posted_cash = posted_cash
                    .checked_add(posting.amount_nanos)
                    .context("lifecycle cash overflow")?;

                if let Some(expiration) = posting.delivery {
                    anyhow::ensure!(
                        delivery.replace(expiration).is_none(),
                        "multiple option expiration postings"
                    );
                }
                evidence.insert(format!("operation:{id}"), posting.evidence);
            }
        }
        anyhow::ensure!(
            deposit_cash.scale() == 9 && initial_cash == deposit_cash.mantissa(),
            "opening class cash differs from confirmed deposits"
        );

        for settlement in &executions {
            if let Some(interest) = settlement.accrued_interest {
                let first = settlement
                    .fills
                    .first()
                    .context("missing settlement fills")?;
                let key = if settlement.fills.len() == 1 {
                    format!("trade:{}", first.trade_id)
                } else {
                    format!("bond_order:{}", first.venue_order_id)
                };
                evidence.insert(
                    key,
                    json!({
                        "accrued_interest_nanos": interest.amount_nanos.to_string(),
                        "dirty_payment_nanos": settlement.reported_payment.amount_nanos.to_string(),
                    }),
                );
            }
        }
        let after = owner.account_observation(verified).await?;
        before.verify_convergence(&after, clock(), self.max_age_ns, self.max_age_ns)?;
        anyhow::ensure!(
            owner.active_requests().await?.is_empty(),
            "broker order inventory changed during reconciliation"
        );
        let (mut cash, mut units, fills) = exact_ledger(initial_cash, executions)?;

        if let Some(expiration) = &delivery {
            anyhow::ensure!(
                units == expiration.signed_qty
                    && fills
                        .last()
                        .is_some_and(|last| last.ts_event <= expiration.close.ts_event),
                "option expiration differs from the retained trade inventory"
            );
            units = Decimal::ZERO;
        }
        cash = cash
            .checked_add(posted_cash)
            .context("lifecycle balance overflow")?;
        let locked = if self.verified.manifest.family == InstrumentFamily::Future {
            owner
                .withdrawal_observation()
                .await?
                .verify_futures_guarantee(&after, clock(), self.max_age_ns)?
        } else {
            anyhow::ensure!(
                after.blocked_money.iter().all(|row| row.amount_nanos == 0),
                "unexpected sandbox class cash reservation"
            );
            0
        };
        let balances = self.verify_inventory(&after, cash, units, locked)?;
        Ok(ClassCut {
            orders,
            facts: fills.iter().map(fact).collect(),
            units,
            balances,
            at: after.portfolio_window.received_at,
            delivery,
            evidence,
            futures_margin: after.futures_margin,
        })
    }

    fn verify_inventory(
        &self,
        inventory: &AccountObservation,
        rub: i128,
        units: Decimal,
        locked: i128,
    ) -> anyhow::Result<Vec<AccountBalance>> {
        let wallet = |currency| {
            inventory
                .money
                .iter()
                .find(|row| row.currency == currency)
                .map_or(0, |row| row.amount_nanos)
        };
        let rub_currency = Currency::RUB();
        anyhow::ensure!(
            rub >= locked && wallet(rub_currency) == rub,
            "class wallet or reservations disagree with executed operations"
        );
        anyhow::ensure!(
            inventory
                .money
                .iter()
                .all(|row| row.currency == rub_currency || Some(row.currency) == self.asset_wallet),
            "unscoped broker wallet"
        );
        let mut balances = vec![balance(rub_currency, rub, locked)?];

        if let Some(asset) = self.asset_wallet {
            inventory.verify_positions(&HashMap::new())?;
            let mapping = &self.verified.manifest.mapping;
            let position_uid = &self.verified.manifest.position_uid;
            let position = inventory
                .currency_rows
                .iter()
                .find(|row| row.uid == mapping.uid);
            anyhow::ensure!(
                position.is_none_or(|row| row.position_uid == *position_uid)
                    && position.map_or(Decimal::ZERO, |row| row.quantity) == units,
                "deliverable asset portfolio quantity disagrees with operations"
            );
            let amount = wallet(asset);
            anyhow::ensure!(
                Decimal::try_from_i128_with_scale(amount, 9)? == units,
                "deliverable asset wallet differs from verified position"
            );
            balances.push(balance(asset, amount, 0)?);
        } else {
            inventory.verify_positions(&HashMap::from([(self.instrument(), units)]))?;
        }
        Ok(balances)
    }
}

fn exact_ledger(
    initial: i128,
    executions: Vec<SandboxSettlement>,
) -> anyhow::Result<(i128, Decimal, Vec<FillReport>)> {
    let mut cash = initial;
    let mut quantity = Decimal::ZERO;
    let mut seen = HashSet::new();
    let mut fills = Vec::new();

    for settlement in executions {
        if let Some(principal) = settlement.cash_principal {
            cash = cash
                .checked_add(principal.amount_nanos)
                .context("class principal overflow")?;
        }
        fills.extend(settlement.fills);
    }
    fills.sort_unstable_by_key(|fill| (fill.ts_event, fill.trade_id));

    for fill in &fills {
        anyhow::ensure!(
            seen.insert(fill.trade_id),
            "duplicate settlement trade identity"
        );
        let amount = fill.last_qty.as_decimal();
        quantity = quantity
            .checked_add(if fill.order_side == OrderSide::Buy {
                amount
            } else {
                -amount
            })
            .context("class position overflow")?;
        anyhow::ensure!(quantity >= Decimal::ZERO, "class inventory became short");
        let mut fee = fill.commission.as_decimal();
        fee.rescale(9);
        anyhow::ensure!(
            fee == fill.commission.as_decimal() && fee.scale() == 9,
            "inexact settlement fee"
        );
        cash = cash
            .checked_sub(fee.mantissa())
            .context("class settlement cash overflow")?;
    }
    Ok((cash, quantity, fills))
}

pub(crate) fn fact(fill: &FillReport) -> ExecutionFillFact {
    ExecutionFillFact {
        account_id: fill.account_id,
        instrument_id: fill.instrument_id,
        venue_order_id: fill.venue_order_id,
        trade_id: fill.trade_id,
        order_side: fill.order_side,
        last_qty: fill.last_qty,
        last_px: fill.last_px,
        commission: FillCommission::Final(fill.commission),
        liquidity_side: fill.liquidity_side,
        client_order_id: fill.client_order_id,
        venue_position_id: fill.venue_position_id,
        ts_event: fill.ts_event,
        ts_init: fill.ts_init,
    }
}

fn balance(currency: Currency, amount: i128, locked: i128) -> anyhow::Result<AccountBalance> {
    let money = |nanos| -> anyhow::Result<Money> {
        Ok(Money::from_decimal_exact(
            Decimal::try_from_i128_with_scale(nanos, 9)?,
            currency,
        )?)
    };
    Ok(AccountBalance::new_checked(
        money(amount)?,
        money(locked)?,
        money(amount - locked)?,
    )?)
}

pub(crate) fn clock() -> UnixNanos {
    get_atomic_clock_realtime().get_time_ns()
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;

    #[rstest]
    #[case::full(false)]
    #[case::cancelled_remainder(true)]
    fn sandbox_split_bond_settlement_survives_reopen(#[case] cancelled: bool) {
        use nautilus_model::{
            identifiers::ClientOrderId,
            types::{Price, Quantity},
        };

        use crate::{
            order_journal::OrderJournal,
            orders::{
                BrokerOrderObservation, OrderInstruction, PreparedOrder, tests::bond_fixture,
            },
        };

        let (verified, terms) = bond_fixture();
        let account = AccountId::from("TBANK_SANDBOX-account");
        let request = UUID4::new();
        let requested = if cancelled { 4 } else { 3 };
        let order = PreparedOrder::prepare(
            "account",
            request,
            ClientOrderId::from("bond"),
            &verified,
            &terms,
            OrderSide::Buy,
            OrderInstruction::LimitDay,
            Decimal::from(requested),
            Some(Decimal::from(100)),
            11.into(),
            5,
        )
        .unwrap();
        let observation = BrokerOrderObservation::decode(&order, json!({
            "orderId":"venue", "orderRequestId":request.to_string(), "instrumentUid":"uid",
            "executionReportStatus":if cancelled { "EXECUTION_REPORT_STATUS_CANCELLED" } else { "EXECUTION_REPORT_STATUS_FILL" },
            "lotsRequested":requested.to_string(),"lotsExecuted":"3","direction":"ORDER_DIRECTION_BUY",
            "orderType":"ORDER_TYPE_LIMIT","executedCommission":{"currency":"rub","units":"1"},
            "stages":[{"tradeId":"A","quantity":"1","executionTime":"1970-01-01T00:00:00.000000012Z",
            "price":{"currency":"rub","units":"990"}}]
        }),20.into()).unwrap();
        let mut operation = json!({
            "id":"venue","brokerAccountId":"account","instrumentUid":"uid","positionUid":"pos",
            "state":"OPERATION_STATE_EXECUTED","type":"OPERATION_TYPE_BUY",
            "quantity":requested.to_string(),"quantityDone":"3","quantityRest":(requested-3).to_string(),
            "commission":{"currency":"rub","units":"-1"},"payment":{"currency":"rub","units":"-2996"},
            "accruedInt":{"currency":"rub","units":"6"},
            "tradesInfo":{"trades":[
                {"num":"B","quantity":"2","date":"1970-01-01T00:00:00.000000013Z","price":{"currency":"rub","units":"1000"}},
                {"num":"A","quantity":"1","date":"1970-01-01T00:00:00.000000012Z","price":{"currency":"rub","units":"990"}}
            ]}
        });
        let debit = json!({"parentOperationId":"venue","brokerAccountId":"account","type":"OPERATION_TYPE_BROKER_FEE",
            "state":"OPERATION_STATE_EXECUTED","payment":{"currency":"rub","units":"-1"}});
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bonds.jsonl");
        let mut journal = OrderJournal::create(&path, "account").unwrap();
        journal.admit_submit(order).unwrap();
        journal.observe(observation).unwrap();
        drop(journal);

        for _ in 0..2 {
            let journal = OrderJournal::reopen(&path, "account").unwrap();
            let order = journal.order(request).unwrap();
            let observation = journal.latest(request).unwrap();
            let settle = |op| {
                reports::sandbox_settlement(
                    account,
                    order,
                    observation,
                    &verified,
                    &terms,
                    op,
                    Some(&debit),
                )
            };
            let settlement = settle(operation.clone()).unwrap();
            assert_eq!(
                settlement.accrued_interest.unwrap().amount_nanos,
                6_000_000_000
            );
            assert!(
                exact_ledger(
                    4_000_000_000_000,
                    vec![settlement.clone(), settlement.clone()]
                )
                .is_err()
            );
            let (cash, units, fills) = exact_ledger(4_000_000_000_000, vec![settlement]).unwrap();
            assert_eq!(cash, 1_003_000_000_000);
            assert_eq!(units, Decimal::from(3));
            assert_eq!(fills.len(), 2);
            assert_eq!(fills[0].last_px, Price::from("99.00"));
            assert_eq!(fills[1].last_qty, Quantity::from(2));
            assert_eq!(
                fills[0].commission.as_decimal(),
                Decimal::new(333_333_333, 9)
            );
            assert_eq!(
                fills[1].commission.as_decimal(),
                Decimal::new(666_666_667, 9)
            );
            assert!(
                reports::sandbox_execution(
                    account,
                    order,
                    observation,
                    &verified,
                    &terms,
                    operation.clone(),
                    Some(&debit)
                )
                .is_err()
            );

            for (key, value) in [
                ("/quantityDone", "2"),
                ("/accruedInt/units", "2"),
                ("/payment/units", "-2995"),
                (
                    "/tradesInfo/trades/0/num",
                    operation["tradesInfo"]["trades"][1]["num"]
                        .as_str()
                        .unwrap(),
                ),
                ("/tradesInfo/trades/0/price/units", "1001"),
            ] {
                let mut wrong = operation.clone();
                *wrong.pointer_mut(key).unwrap() = json!(value);
                assert!(settle(wrong).is_err(), "{key}");
            }
            operation["tradesInfo"]["trades"]
                .as_array_mut()
                .unwrap()
                .reverse();
        }
    }

    #[rstest]
    fn preserves_retained_lifecycle_history() {
        let credit =
            json!({"amount_nanos": "1000000000", "type": "OPERATION_TYPE_ACCRUING_VARMARGIN"});
        let mut cut = ClassCut {
            orders: vec![],
            facts: vec![],
            units: Decimal::ONE,
            balances: vec![],
            at: 2_u64.into(),
            delivery: None,
            evidence: BTreeMap::from([("operation:credit".to_owned(), credit.clone())]),
            futures_margin: None,
        };
        let retained = AccountState::new(
            AccountId::from("TBANK_SANDBOX-test"),
            AccountType::Margin,
            vec![],
            vec![],
            true,
            UUID4::new(),
            1_u64.into(),
            1_u64.into(),
            Some(Currency::RUB()),
        )
        .with_info(Some(Params::new(
            [(
                ACCOUNT_EVIDENCE.to_owned(),
                json!({"operation:credit": credit}),
            )]
            .into(),
        )));

        assert!(cut.verify_evidence(&retained).is_ok());
        cut.evidence.insert(
            "operation:later".to_owned(),
            json!({"amount_nanos": "-500000000"}),
        );
        assert!(cut.verify_evidence(&retained).is_ok());
        cut.evidence.get_mut("operation:credit").unwrap()["amount_nanos"] = json!("500000000");
        assert!(cut.verify_evidence(&retained).is_err());
        cut.evidence.remove("operation:credit");
        assert!(cut.verify_evidence(&retained).is_err());
    }
}

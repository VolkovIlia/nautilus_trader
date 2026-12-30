//! Exact bond cost and income for reconciled T-Bank account events.

use std::collections::{BTreeMap, HashMap, HashSet};

use anyhow::Context;
use nautilus_core::{Params, UUID4, UnixNanos};
use nautilus_model::{
    accounts::{Account, AccountAny},
    enums::{AccountType, OrderSide},
    events::AccountState,
    financial::{
        BondConsideration, ExactMoney, FinancialPosition, MarginRates, MoneyTerms,
        PositionTreatment, QuantityUnit, QuoteConvention, ReportedBondHistory, ReportedBondIncome,
        ReportedBondValuation, ReportedDividendIncome,
    },
    identifiers::{InstrumentId, TradeId},
    reports::{ExecutionFillFact, FillCommission, FillReport},
    types::{AccountBalance, Currency},
};
use rust_decimal::Decimal;
use serde_json::json;

use crate::{
    accounts::AccountObservation,
    history_recovery::{
        BOND_COUPON_INFO, BOND_PRINCIPAL_INFO, BondPrincipalPosting, DIVIDEND_INFO,
        ReconciledSpotHistory,
    },
    provider::{InstrumentFamily, VerifiedInstrument},
};

pub(crate) struct BondBasis {
    pub totals: (i128, i128),
    pub history: ReportedBondHistory,
}

// Replay only the reconciled operation set. The dated position owns cost allocation,
// including the last residual on a partial close. It never mutates broker cash.
pub(crate) fn settled_basis<'a>(
    executions: impl IntoIterator<Item = (&'a [FillReport], ExactMoney, Option<ExactMoney>)>,
    terms: impl Fn(&FillReport) -> anyhow::Result<MoneyTerms>,
    posted_income: i128,
) -> anyhow::Result<BondBasis> {
    let mut trades = Vec::new();

    for (fills, reported_payment, accrued) in executions {
        let interest = accrued.context("missing bond interest")?;
        anyhow::ensure!(
            interest.currency == reported_payment.currency && interest.amount_nanos >= 0,
            "invalid bond accrued interest"
        );
        let quantity = fills.iter().try_fold(Decimal::ZERO, |sum, fill| {
            sum.checked_add(fill.last_qty.as_decimal())
                .context("bond quantity overflow")
        })?;
        let per_unit = Decimal::try_from_i128_with_scale(interest.amount_nanos, 9)?
            .checked_div(quantity)
            .context("invalid bond quantity")?;
        let mut payment = 0_i128;

        for fill in fills {
            let money = terms(fill)?;
            let quantity = fill.last_qty.as_decimal();
            let delta = if fill.order_side == OrderSide::Buy {
                quantity
            } else {
                -quantity
            };
            let dirty = money
                .bond_consideration(
                    fill.last_px.as_decimal(),
                    delta,
                    QuantityUnit::Native,
                    per_unit,
                )?
                .dirty()?;
            anyhow::ensure!(
                dirty.currency == interest.currency && fill.commission.currency == dirty.currency,
                "bond currency mismatch"
            );
            payment = payment
                .checked_sub(dirty.amount_nanos)
                .context("bond consideration overflow")?;
            trades.push((fill, money, delta, per_unit));
        }
        anyhow::ensure!(
            payment == reported_payment.amount_nanos,
            "bond replay payment mismatch"
        );
    }
    trades.sort_unstable_by_key(|(fill, ..)| (fill.ts_event, fill.trade_id));
    replay_basis(
        trades,
        posted_income,
        |position, (fill, money, delta, accrued)| {
            let prior = position.unwrap_or_else(|| {
                FinancialPosition::empty(
                    fill.instrument_id,
                    PositionTreatment::Bond,
                    money.currency,
                )
            });
            let mut fee = fill.commission.as_decimal();
            fee.rescale(9);
            anyhow::ensure!(
                fee.scale() == 9 && fee == fill.commission.as_decimal(),
                "inexact bond fee"
            );
            let (next, _) = prior.prepare_fill(
                money,
                fill.trade_id.as_str(),
                fill.ts_event,
                delta,
                fill.last_px.as_decimal(),
                Some(accrued),
                ExactMoney {
                    currency: money.currency,
                    amount_nanos: fee.mantissa(),
                },
            )?;
            Ok((next, Some(fill.trade_id), fill.ts_event))
        },
    )
}

enum ReportedLeg<'a> {
    Fill(TradeId, Decimal, BondConsideration, ExactMoney),
    Principal(&'a BondPrincipalPosting),
}

fn apply_principal(
    position: &FinancialPosition,
    posting: &BondPrincipalPosting,
    tick: Decimal,
) -> anyhow::Result<FinancialPosition> {
    anyhow::ensure!(
        position.quantity() == Decimal::from(posting.units),
        "repayment quantity differs from settled bond position"
    );
    let currency = Currency::RUB();
    let terms = |nominal| MoneyTerms {
        currency,
        lot_size: Decimal::ONE,
        quantity_increment: Decimal::ONE,
        price_increment: tick,
        margin: MarginRates::default(),
        quotation: QuoteConvention::CleanPercent {
            nominal,
            nominal_currency: currency,
            nominal_fx: None,
        },
    };
    let (position, _) = position.prepare_principal(
        terms(posting.nominal_before),
        terms(posting.nominal_after),
        posting.at,
        ExactMoney {
            currency,
            amount_nanos: posting.amount_nanos,
        },
    )?;
    Ok(position)
}

fn replay_basis<T>(
    trades: Vec<T>,
    posted_income: i128,
    apply: impl Fn(
        Option<FinancialPosition>,
        T,
    ) -> anyhow::Result<(FinancialPosition, Option<TradeId>, UnixNanos)>,
) -> anyhow::Result<BondBasis> {
    let mut history = ReportedBondHistory {
        income: posted_income,
        ..Default::default()
    };
    let mut ids = Vec::new();
    let mut realized = posted_income;
    let mut position = None;
    for trade in trades {
        let (next, id, at) = apply(position.take(), trade)?;
        anyhow::ensure!(next.quantity() >= Decimal::ZERO, "short bond inventory");
        ids.extend(id);

        if next.quantity().is_zero() {
            history
                .closed
                .push((std::mem::take(&mut ids), at, next.realized(next.currency())));
            realized = realized
                .checked_add(next.realized(next.currency()))
                .context("bond realized overflow")?;
        } else {
            position = Some(next);
        }
    }

    if let Some(position) = position {
        let basis = position
            .clean_basis()
            .checked_add(position.accrued_basis())
            .context("dirty basis overflow")?;
        realized = realized
            .checked_add(position.realized(position.currency()))
            .context("bond realized overflow")?;
        history.open = position.realized(position.currency());
        Ok(BondBasis {
            totals: (basis, realized),
            history,
        })
    } else {
        Ok(BondBasis {
            totals: (0, realized),
            history,
        })
    }
}

// The caller has matched the journal cut and all native holdings against a
// fresh inventory. A mark-only event does not certify a new history replay.
pub(crate) fn renew_marks(
    native: &AccountAny,
    balance: AccountBalance,
    at: UnixNanos,
    inventory: &AccountObservation,
    max_age_ns: u64,
    values: Vec<ReportedBondValuation>,
) -> anyhow::Result<AccountState> {
    let account = Account::id(native);
    let window = inventory.portfolio_window;
    let deadline = window
        .started_at
        .as_u64()
        .checked_add(max_age_ns)
        .context("mark expiry overflow")?;
    anyhow::ensure!(
        inventory.account == account.get_issuers_id()
            && window.started_at <= window.received_at
            && window.received_at <= at
            && at.as_u64() <= deadline
            && crate::recovery::reported_rub_balance(native)? == balance,
        "bond mark refresh changed account, balance or observation window"
    );
    let mut rows = BTreeMap::new();

    let prior = native
        .last_event()
        .context("missing prior bond valuation")?;

    for mut value in values {
        anyhow::ensure!(
            value.account == account && value.observed_at <= window.started_at,
            "bond mark predates reconciled basis"
        );
        let quantity = inventory
            .holdings
            .iter()
            .find(|row| row.instrument == value.instrument)
            .map_or(0, |row| row.quantity);
        anyhow::ensure!(
            value.quantity == Decimal::from(quantity),
            "bond quantity changed during mark refresh"
        );
        value.observed_at = at;
        value.valid_until = deadline.into();
        let mark = inventory.bond_marks.get(&value.instrument);
        value.accrued_mark = if value.quantity.is_zero() {
            Some(0)
        } else {
            mark.map(|amounts| amounts.accrued)
        };
        value.dirty_mark = if value.quantity.is_zero() {
            Some(0)
        } else {
            mark.map(|amounts| amounts.dirty)
        };
        let mut row = value.to_value();

        if let Some(info) = prior
            .info
            .as_ref()
            .and_then(|info| info.get(ReportedBondValuation::KEY))
        {
            let previous = info
                .get("instruments")
                .and_then(|rows| rows.get(value.instrument.to_string()))
                .unwrap_or(info);

            for key in ["trade_history", "redemption"] {
                if let Some(value) = previous.get(key) {
                    row[key] = value.clone();
                }
            }
        }
        anyhow::ensure!(
            rows.insert(value.instrument.to_string(), row).is_none(),
            "duplicate bond valuation"
        );
    }
    // A mark renewal carries confirmed income forward without certifying a fresh cash query.
    let mut info = prior.info.as_ref().map_or_default(Params::to_shared_map);
    info.retain(|key, _| {
        key == ReportedBondIncome::KEY
            || key == BOND_COUPON_INFO
            || key == BOND_PRINCIPAL_INFO
            || key == DIVIDEND_INFO
            || key == ReportedDividendIncome::KEY
    });
    info.insert(
        ReportedBondValuation::KEY.to_owned(),
        json!({"instruments":rows}).into(),
    );
    Ok(AccountState::new(
        account,
        AccountType::Cash,
        vec![balance],
        vec![],
        true,
        UUID4::new(),
        at,
        at,
        Some(Currency::RUB()),
    )
    .with_info(Some(Params::from_shared(info))))
}

type BondFills = HashMap<(InstrumentId, TradeId), FillReport>;
pub(crate) type BondSettlements =
    HashMap<(InstrumentId, TradeId), (crate::reports::BondTradeCash, i128)>;

enum BondSource<'a> {
    Journal(&'a [ExecutionFillFact]),
    Reports(BondSettlements),
}

// The account cash total includes all instruments and external transfers.
// Attribute each issue only from its own confirmed operations and coupons.
impl ReconciledSpotHistory {
    fn journal_bond_fills(
        &self,
        event: &AccountState,
        verified: &[VerifiedInstrument],
        retained: &[ExecutionFillFact],
    ) -> anyhow::Result<(BondFills, HashSet<InstrumentId>)> {
        let mut fills = HashMap::new();
        let mut pending = HashSet::new();
        let mut retained_bonds = HashMap::new();
        let issues: HashSet<_> = verified
            .iter()
            .filter(|item| item.manifest.family == InstrumentFamily::Bond)
            .map(|item| item.manifest.mapping.instrument)
            .collect();

        for fact in retained
            .iter()
            .filter(|fact| issues.contains(&fact.instrument_id))
        {
            anyhow::ensure!(
                retained_bonds
                    .insert((fact.instrument_id, fact.trade_id), fact)
                    .is_none(),
                "duplicate retained bond trade"
            );
        }

        for fact in self.opening_execution_facts(event.account_id, verified)? {
            if !issues.contains(&fact.instrument_id) {
                continue;
            }
            let mut fill = fact.into_final_report()?;

            if let Some(actual) = retained_bonds.remove(&(fill.instrument_id, fill.trade_id)) {
                // Operations may truncate the OrderState time to milliseconds.
                // Keep the exact native ordering, including ties on partial fills.
                anyhow::ensure!(
                    actual.account_id == fill.account_id
                        && actual.instrument_id == fill.instrument_id
                        && actual.venue_order_id == fill.venue_order_id
                        && actual.order_side == fill.order_side
                        && actual.last_qty == fill.last_qty
                        && actual.last_px == fill.last_px
                        && crate::orders::operation_trade_time_matches(
                            fill.ts_event,
                            actual.ts_event,
                            true
                        ),
                    "retained bond trade conflicts with confirmed history"
                );
                fill.ts_event = actual.ts_event;

                if let FillCommission::Final(fee) = actual.commission {
                    anyhow::ensure!(
                        fee.currency == fill.commission.currency && fee == fill.commission,
                        "retained bond commission conflicts with confirmed history"
                    );
                } else {
                    pending.insert(fill.instrument_id);
                }
            }
            anyhow::ensure!(
                fills
                    .insert((fill.instrument_id, fill.trade_id), fill)
                    .is_none(),
                "duplicate bond trade"
            );
        }
        anyhow::ensure!(
            retained_bonds.is_empty(),
            "retained bond executions missing from history"
        );
        Ok((fills, pending))
    }

    pub(crate) fn attach_bond_values(
        &self,
        event: &mut AccountState,
        verified: &[VerifiedInstrument],
        inventory: &AccountObservation,
        max_age_ns: u64,
        retained: &[ExecutionFillFact],
    ) -> anyhow::Result<()> {
        self.attach_values(
            event,
            verified,
            inventory,
            max_age_ns,
            BondSource::Journal(retained),
        )
    }

    pub(crate) fn attach_reported_bond_values(
        &self,
        event: &mut AccountState,
        verified: &[VerifiedInstrument],
        inventory: &AccountObservation,
        max_age_ns: u64,
        settlements: BondSettlements,
    ) -> anyhow::Result<()> {
        self.attach_values(
            event,
            verified,
            inventory,
            max_age_ns,
            BondSource::Reports(settlements),
        )
    }

    fn attach_values(
        &self,
        event: &mut AccountState,
        verified: &[VerifiedInstrument],
        inventory: &AccountObservation,
        max_age_ns: u64,
        mut source: BondSource<'_>,
    ) -> anyhow::Result<()> {
        if !self
            .executions
            .iter()
            .any(|execution| execution.bond_cash.is_some())
        {
            return Ok(());
        }
        let currency = Currency::RUB();
        let observed_at = event.ts_event;
        let window = inventory.portfolio_window;
        anyhow::ensure!(
            self.account == event.account_id.get_issuers_id()
                && inventory.account == self.account
                && event.is_reported
                && event.base_currency == Some(currency)
                && self.as_of <= observed_at
                && window.started_at <= window.received_at
                && window.received_at <= observed_at
                && matches!(event.balances.as_slice(), [wallet] if wallet.currency == currency
                    && wallet.total.as_decimal() == Decimal::try_from_i128_with_scale(self.cash_nanos, 9)?),
            "bond valuation account or observation mismatch"
        );
        inventory.verify_positions(&self.positions)?;
        let deadline = window
            .started_at
            .as_u64()
            .checked_add(max_age_ns)
            .context("bond mark expiry overflow")?;
        let (mut fills, pending) = match source {
            BondSource::Journal(retained) => self.journal_bond_fills(event, verified, retained)?,
            BondSource::Reports(_) => (HashMap::new(), HashSet::new()),
        };
        let mut rows = BTreeMap::new();

        for issue in verified
            .iter()
            .filter(|item| item.manifest.family == InstrumentFamily::Bond)
        {
            let instrument = issue.manifest.mapping.instrument;
            let mut executions = Vec::new();
            let mut confirmed = Vec::new();
            let mut net = self.bond_income(instrument)?;
            let income = net;
            let mut quantity = Decimal::ZERO;

            for execution in self
                .executions
                .iter()
                .filter(|row| row.instrument_id == instrument)
            {
                let amounts = execution
                    .bond_cash
                    .context("missing bond operation payment")?;
                let dirty = amounts.dirty()?;
                let payment = if execution.side == OrderSide::Buy {
                    -dirty
                } else {
                    dirty
                };
                net = net
                    .checked_add(payment)
                    .and_then(|v| v.checked_sub(execution.commission_nanos))
                    .context("bond settlement balance overflow")?;
                let mut legs = Vec::new();

                for trade in &execution.trades {
                    if let BondSource::Reports(rows) = &mut source {
                        let (cash, fee) = rows
                            .remove(&(instrument, trade.id))
                            .context("missing reported bond settlement")?;
                        let sign = if execution.side == OrderSide::Buy {
                            1_i128
                        } else {
                            -1
                        };
                        let delta = Decimal::from(trade.units) * Decimal::from(sign);
                        quantity = quantity
                            .checked_add(delta)
                            .context("bond position overflow")?;
                        let signed = |amount: i128| ExactMoney {
                            currency,
                            amount_nanos: sign * amount,
                        };
                        cash.dirty()?;
                        confirmed.push((
                            trade.at,
                            trade.id,
                            delta,
                            BondConsideration {
                                clean: signed(cash.clean_nanos),
                                accrued: signed(cash.accrued_nanos),
                            },
                            ExactMoney {
                                currency,
                                amount_nanos: fee,
                            },
                        ));
                        continue;
                    }
                    let fill = fills
                        .remove(&(instrument, trade.id))
                        .context("missing settled bond trade")?;
                    let units = fill.last_qty.as_decimal();
                    quantity = quantity
                        .checked_add(if execution.side == OrderSide::Buy {
                            units
                        } else {
                            -units
                        })
                        .context("bond position overflow")?;
                    legs.push(fill);
                }

                if legs.is_empty() {
                    continue;
                }
                executions.push((
                    legs,
                    ExactMoney {
                        currency,
                        amount_nanos: payment,
                    },
                    ExactMoney {
                        currency,
                        amount_nanos: amounts.accrued_nanos,
                    },
                ));
            }
            let (last_fill_at, last_trade, basis) = if confirmed.is_empty() {
                let Some(last) = executions
                    .iter()
                    .flat_map(|(legs, ..)| legs)
                    .max_by_key(|fill| (fill.ts_event, fill.trade_id))
                else {
                    continue;
                };
                // An aggregate debit cannot finalize an active order's pending
                // commissions. Other fully settled issues remain independently valued.
                if pending.contains(&instrument) {
                    continue;
                }
                // Only unchanged fixed RUB nominal and one security per lot are
                // admitted here. Broker executions provide the historical clean
                // price and accrual. Never substitute today's reference interest.
                let money = MoneyTerms {
                    currency,
                    lot_size: Decimal::ONE,
                    quantity_increment: Decimal::ONE,
                    price_increment: Decimal::try_new(
                        1,
                        u32::from(issue.manifest.mapping.price_precision),
                    )?,
                    margin: MarginRates::default(),
                    quotation: QuoteConvention::CleanPercent {
                        nominal: issue.production_bond_history_nominal()?,
                        nominal_currency: currency,
                        nominal_fx: None,
                    },
                };
                let basis = settled_basis(
                    executions.iter().map(|(legs, payment, interest)| {
                        (legs.as_slice(), *payment, Some(*interest))
                    }),
                    |_| Ok(money),
                    income,
                )?;
                (last.ts_event, last.trade_id, basis)
            } else {
                confirmed.sort_unstable_by_key(|(at, id, ..)| (*at, *id));
                // Trade IDs identify fills but cannot order opposite sides within a timestamp.
                anyhow::ensure!(
                    confirmed.windows(2).all(|pair| pair[0].0 != pair[1].0
                        || pair[0].2.is_sign_negative() == pair[1].2.is_sign_negative()),
                    "ambiguous simultaneous bond settlements"
                );
                let &(at, id, ..) = confirmed.last().context("missing bond settlement")?;
                let mut events = confirmed
                    .into_iter()
                    .map(|(at, id, delta, amounts, fee)| {
                        (at, ReportedLeg::Fill(id, delta, amounts, fee))
                    })
                    .collect::<Vec<_>>();

                for payment in self
                    .bond_principal
                    .iter()
                    .filter(|p| p.instrument_id == instrument)
                {
                    net = net
                        .checked_add(payment.amount_nanos)
                        .context("principal credit overflow")?;

                    if payment.nominal_after.is_zero() {
                        quantity = Decimal::ZERO;
                    }
                    events.push((payment.at, ReportedLeg::Principal(payment)));
                }
                // Preserve the deterministic fill ordering at equal timestamps.
                events.sort_by_key(|(at, _)| *at);
                let basis = replay_basis(events, income, |position, (at, event)| match event {
                    ReportedLeg::Fill(id, delta, amounts, fee) => {
                        let prior = position.unwrap_or_else(|| {
                            FinancialPosition::empty(instrument, PositionTreatment::Bond, currency)
                        });
                        let (next, _) = prior.prepare_settled_bond_fill(
                            id.as_str(),
                            at,
                            delta,
                            amounts,
                            fee,
                        )?;
                        Ok((next, Some(id), at))
                    }
                    ReportedLeg::Principal(payment) => {
                        let prior = position.context("missing principal position")?;
                        let next = apply_principal(&prior, payment, issue.min_price_increment)?;
                        Ok((next, None, at))
                    }
                })?;
                (at, id, basis)
            };
            let BondBasis {
                totals: (remaining_dirty_basis, realized_net),
                history,
            } = basis;
            anyhow::ensure!(
                last_fill_at <= self.as_of
                    && quantity == self.positions.get(&instrument).copied().unwrap_or_default()
                    && net.checked_add(remaining_dirty_basis) == Some(realized_net),
                "bond basis differs from confirmed operations"
            );
            let mark = inventory
                .bond_marks
                .get(&instrument)
                .filter(|_| deadline >= observed_at.as_u64());
            let value = ReportedBondValuation {
                account: event.account_id,
                instrument,
                currency,
                quantity,
                last_trade,
                last_fill_at,
                observed_at,
                valid_until: UnixNanos::from(deadline).max(observed_at),
                remaining_dirty_basis,
                realized_net,
                dirty_mark: if quantity.is_zero() {
                    Some(0)
                } else {
                    mark.map(|amounts| amounts.dirty)
                },
                accrued_mark: if quantity.is_zero() {
                    Some(0)
                } else {
                    mark.map(|amounts| amounts.accrued)
                },
            };
            let mut row = value.to_value_with_trades(&history);
            if let Some(credit) = self
                .bond_principal
                .iter()
                .find(|p| p.instrument_id == instrument && p.nominal_after.is_zero())
            {
                row["redemption"] = json!({
                    "postings": BOND_PRINCIPAL_INFO,
                    "operation_id": credit.operation_id,
                });
            }
            anyhow::ensure!(
                rows.insert(instrument.to_string(), row).is_none(),
                "duplicate reported bond"
            );
        }

        if let BondSource::Reports(rows) = source {
            anyhow::ensure!(rows.is_empty(), "unattributed bond settlements");
        }
        anyhow::ensure!(fills.is_empty(), "unattributed bond executions");
        let mut info = event.info.as_ref().map_or_default(Params::to_shared_map);
        info.insert(
            ReportedBondValuation::KEY.to_owned(),
            json!({"instruments":rows}).into(),
        );
        event.info = Some(Params::from_shared(info));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::RefCell, rc::Rc};

    use nautilus_common::{cache::Cache, clock::VirtualClock};
    use nautilus_core::UUID4;
    use nautilus_model::{
        accounts::{AccountAny, CashAccount},
        enums::{AccountType, OmsType, OrderType},
        financial::TermsBook,
        identifiers::{AccountId, InstrumentId, Symbol, TraderId, VenueOrderId},
        instruments::{Bond, InstrumentAny},
        types::Money,
    };
    use nautilus_portfolio::portfolio::Portfolio;
    use rstest::rstest;

    use super::*;
    use crate::{
        accounts::{ObservationWindow, decode},
        history_recovery::{HistoricalSpotOrder, replay_production},
    };

    #[rstest]
    fn bond_coupon_without_fills_survives_account_restore_without_creating_a_trade() {
        let rub = |units: i64| json!({"currency":"rub","units":units.to_string(),"nano":0});
        let (mut issue, _) = crate::orders::tests::bond_fixture();
        let id = InstrumentId::from("OFZ.MOEX");
        issue.manifest.mapping.instrument = id;
        let verified = [issue];
        let window = ObservationWindow {
            started_at: 20.into(),
            received_at: 21.into(),
        };
        let inventory = decode(
            "account",
            json!({"accountId":"account","money":[rub(1012)],"securities":[]}),
            json!({"accountId":"account","positions":[],"totalAmountShares":rub(0),
                "totalAmountEtf":rub(0),"totalAmountCurrencies":rub(1012),
                "totalAmountBonds":rub(0),"totalAmountPortfolio":rub(1012)}),
            &verified,
            (window, window),
        )
        .unwrap();
        let operations = vec![
            json!({"id":"deposit","type":"OPERATION_TYPE_INPUT","payment":rub(1000),
                "brokerAccountId":"account","state":"OPERATION_STATE_EXECUTED",
                "date":"1970-01-01T00:00:00.000000003Z"}),
            json!({"id":"coupon","type":"OPERATION_TYPE_COUPON","payment":rub(12),
                "brokerAccountId":"account","state":"OPERATION_STATE_EXECUTED",
                "positionUid":"pos","date":"1970-01-01T00:00:00.000000014Z"}),
        ];
        let history = replay_production(
            "account",
            1.into(),
            19.into(),
            operations,
            &inventory,
            &verified,
        )
        .unwrap();
        let account = AccountId::from("TBANK_PRODUCTION-account");
        let mut event = AccountState::new(
            account,
            AccountType::Cash,
            vec![inventory.recovery_cash_balance(history.cash_nanos).unwrap()],
            vec![],
            true,
            UUID4::new(),
            22.into(),
            22.into(),
            Some(Currency::RUB()),
        );
        history.attach_cash_postings(&mut event).unwrap();
        history
            .attach_bond_values(&mut event, &verified, &inventory, 10, &[])
            .unwrap();
        let event: AccountState =
            serde_json::from_slice(&serde_json::to_vec(&event).unwrap()).unwrap();
        for conflicting in [
            json!({"instrument":"OFZ.MOEX"}),
            json!({"instruments":{"OFZ.MOEX":{}}}),
        ] {
            let mut changed = event.clone();
            let mut info = event.info.as_ref().unwrap().to_shared_map();
            info.insert(ReportedBondValuation::KEY.to_owned(), conflicting.into());
            changed.info = Some(Params::from_shared(info));
            assert!(ReportedBondIncome::resolve(&changed, changed.ts_event).is_none());
        }
        let mut cache = Cache::new(None, None);
        cache
            .add_account(AccountAny::Cash(CashAccount::new(event, false, false)))
            .unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().set_time(25.into());
        let mut portfolio = Portfolio::new(clock, Rc::new(RefCell::new(cache)), None);
        assert_eq!(portfolio.total_pnl(&id), Some(Money::from("12 RUB")));
        let snapshot = portfolio.build_snapshot(&account).unwrap();
        assert!(!snapshot.is_stale);
        assert_eq!(snapshot.total_equity, vec![Money::from("1012 RUB")]);
        assert_eq!(snapshot.realized_pnls, vec![Money::from("12 RUB")]);
        assert!(
            portfolio
                .recorded_realized_pnl_amounts(Currency::RUB())
                .is_empty()
        );
    }

    #[rstest]
    fn floating_bond_replays_partial_sale_and_coupon_in_portfolio() {
        let rub = |units: i64| json!({"currency":"rub","units":units.to_string(),"nano":0});
        let (mut issue, terms) = crate::orders::tests::bond_fixture();
        issue.source["instrument"]["floatingCouponFlag"] = json!(true);
        issue.source["instrument"]["indexedNominalFlag"] = json!(false);
        issue.source["instrument"]["aciValue"] = rub(27);
        let id = terms.instrument;
        let book = TermsBook::new(vec![terms]).unwrap();
        let bond = Bond::new(
            id,
            id.symbol,
            1.into(),
            100.into(),
            2.into(),
            2.into(),
            2,
            &book,
        )
        .unwrap();
        let verified = [issue];
        let mut operations = vec![
            json!({"id":"deposit","type":"OPERATION_TYPE_INPUT","payment":rub(10000),
                   "date":"1970-01-01T00:00:00.000000003Z"}),
            json!({"id":"coupon","type":"OPERATION_TYPE_COUPON","payment":rub(12),
                   "instrumentUid":"uid","positionUid":"pos","date":"1970-01-01T00:00:00.000000014Z"}),
        ];

        for (order, side, qty, price, accrued, payment, at) in [
            ("first", "BUY", "2", 500, 4, -1004, 10),
            ("second", "BUY", "2", 510, 6, -1026, 11),
            ("sale", "SELL", "1", 520, 4, 524, 12),
        ] {
            let date = format!("1970-01-01T00:00:00.0000000{at}Z");
            operations.push(
                json!({"id":order,"type":format!("OPERATION_TYPE_{side}"),"date":date,
                "instrumentUid":"uid","positionUid":"pos","quantity":qty,"quantityDone":qty,
                "commission":rub(-1),"payment":rub(payment),"accruedInt":rub(accrued),
                "tradesInfo":{"trades":[{"num":format!("trade-{order}"),
                "quantity":qty,"price":rub(price),"date":date}]}}),
            );
            operations.push(
                json!({"id":format!("fee-{order}"),"parentOperationId":order,
                "type":"OPERATION_TYPE_BROKER_FEE","date":date,"payment":rub(-1)}),
            );
        }

        for op in &mut operations {
            op["brokerAccountId"] = json!("account");
            op["state"] = json!("OPERATION_STATE_EXECUTED");
        }
        let window = ObservationWindow {
            started_at: 20.into(),
            received_at: 21.into(),
        };
        let inventory = decode("account",
            json!({"accountId":"account","money":[rub(8503)],"securities":[
                {"instrumentUid":"uid","positionUid":"pos","balance":"3"}]}),
            json!({"accountId":"account","positions":[{"instrumentUid":"uid","positionUid":"pos",
                "instrumentType":"bond","quantity":{"units":"3"},"currentPrice":rub(530),"currentNkd":rub(5)}],
                "totalAmountShares":rub(0),"totalAmountEtf":rub(0),"totalAmountCurrencies":rub(8503),
                "totalAmountBonds":rub(1605),"totalAmountPortfolio":rub(10108)}),
            &verified,(window,window)).unwrap();
        let mut history = replay_production(
            "account",
            1.into(),
            19.into(),
            operations,
            &inventory,
            &verified,
        )
        .unwrap();

        for order in ["first", "second", "sale"] {
            history.orders.insert(
                order.into(),
                HistoricalSpotOrder {
                    venue_order_id: VenueOrderId::from(order),
                    request_id: format!("request-{order}"),
                    order_type: OrderType::Limit,
                    placed_at: 9.into(),
                },
            );
        }
        let account = AccountId::from("TBANK_PRODUCTION-account");
        let mut event = AccountState::new(
            account,
            AccountType::Cash,
            vec![inventory.recovery_cash_balance(history.cash_nanos).unwrap()],
            vec![],
            true,
            UUID4::new(),
            22.into(),
            22.into(),
            Some(Currency::RUB()),
        );
        let mut reported = event.clone();
        let settlements: BondSettlements = history
            .executions
            .iter()
            .map(|execution| {
                assert_eq!(execution.trades.len(), 1);
                (
                    (id, execution.trades[0].id),
                    (execution.bond_cash.unwrap(), execution.commission_nanos),
                )
            })
            .collect();
        let mut ambiguous = history.clone();
        let sale = ambiguous
            .executions
            .iter_mut()
            .find(|row| row.side == OrderSide::Sell)
            .unwrap();
        sale.trades[0].at = 11.into();
        let err = ambiguous
            .attach_reported_bond_values(
                &mut reported,
                &verified,
                &inventory,
                10,
                settlements.clone(),
            )
            .unwrap_err();
        assert!(err.to_string().contains("ambiguous simultaneous"));
        assert_eq!(reported.info, event.info);
        history
            .attach_reported_bond_values(&mut reported, &verified, &inventory, 10, settlements)
            .unwrap();
        let facts = history.opening_execution_facts(account, &verified).unwrap();
        history
            .attach_bond_values(&mut event, &verified, &inventory, 10, &facts)
            .unwrap();
        assert_eq!(event.info, reported.info);
        let instruments = HashMap::from([(id, InstrumentAny::Bond(bond.clone()))]);
        let positions = history
            .native_positions_for_account(account, TraderId::from("TEST-001"), &instruments)
            .unwrap();
        assert_eq!(positions.len(), 1);
        let value = ReportedBondValuation::resolve(&event, &positions[0], 25.into()).unwrap();
        // Three of four securities remain at the average dirty cost of 507.50.
        assert_eq!(value.remaining_dirty_basis, 1_522_500_000_000);
        let mut cache = Cache::new(None, None);
        cache
            .add_account(AccountAny::Cash(CashAccount::new(event, false, false)))
            .unwrap();
        cache.add_instrument(InstrumentAny::Bond(bond)).unwrap();
        cache
            .add_position_without_order(&positions[0], OmsType::Netting)
            .unwrap();
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().set_time(25.into());
        let mut portfolio = Portfolio::new(clock, Rc::new(RefCell::new(cache)), None);
        assert_eq!(
            portfolio.bond_mark_values_for_instrument(&account, &id),
            Some((Money::from("1590 RUB"), Money::from("15 RUB")))
        );
        let snapshot = portfolio.build_snapshot(&account).unwrap();
        assert!(!snapshot.is_stale);
        assert_eq!(snapshot.total_equity, vec![Money::from("10108 RUB")]);
        assert_eq!(snapshot.realized_pnls, vec![Money::from("25.50 RUB")]);
        assert_eq!(snapshot.unrealized_pnls, vec![Money::from("82.50 RUB")]);
    }

    #[rstest]
    #[case::clean(1011, true, false)]
    #[case::dirty(1020, true, false)]
    #[case::partial_interest(1015, false, false)]
    #[case::same_trade_number(1020, true, true)]
    fn mixed_bond_account_reconciles_cost_income_and_marks(
        #[case] bond_total: i64,
        #[case] priced: bool,
        #[case] same_trade_number: bool,
    ) {
        let rub = |units: i64| json!({"currency":"rub","units":units.to_string(),"nano":0});
        let mut verified = Vec::new();
        let mut instruments = HashMap::new();
        let mut securities = Vec::new();
        let mut rows = Vec::new();
        let date = "1970-01-01T00:00:00.000000010Z";
        let mut operations = vec![
            json!({
                "id":"deposit","type":"OPERATION_TYPE_INPUT","payment":rub(2000)
            }),
            json!({
                "id":"coupon","type":"OPERATION_TYPE_COUPON","payment":rub(10),
                "instrumentUid":"A", "positionUid":"pos-A"
            }),
        ];

        for (uid, clean, accrued) in [("A", 499, 2), ("B", 510, 3)] {
            let (mut issue, mut terms) = crate::orders::tests::bond_fixture();
            let id = InstrumentId::new(Symbol::from(uid), "MOEX".into());
            terms.instrument = id;
            issue.manifest.mapping.instrument = id;
            issue.manifest.mapping.uid = uid.into();
            issue.manifest.position_uid = format!("pos-{uid}");
            let book = TermsBook::new(vec![terms]).unwrap();
            let bond = Bond::new(
                id,
                Symbol::from(uid),
                1.into(),
                100.into(),
                2.into(),
                2.into(),
                2,
                &book,
            )
            .unwrap();
            instruments.insert(id, InstrumentAny::Bond(bond));
            securities.push(json!({"instrumentUid":uid,"positionUid":issue.manifest.position_uid,"balance":"1"}));
            rows.push(
                json!({"instrumentUid":uid,"positionUid":issue.manifest.position_uid,
                "instrumentType":"bond","quantity":{"units":"1"},
                "currentPrice":rub(clean+1),"currentNkd":rub(accrued+2)}),
            );
            let number = if same_trade_number {
                "trade-1".to_string()
            } else {
                format!("trade-{uid}")
            };
            operations.push(json!({"id":uid,"type":"OPERATION_TYPE_BUY",
                "instrumentUid":uid,"positionUid":issue.manifest.position_uid,
                "quantity":"1","quantityDone":"1","commission":rub(-1),
                "payment":rub(-clean-accrued),"accruedInt":rub(accrued),
                "tradesInfo":{"trades":[{"num":number,
                "quantity":"1","price":rub(clean),"date":date}]}}));
            operations.push(json!({"id":format!("fee-{uid}"),"parentOperationId":uid,
                "type":"OPERATION_TYPE_BROKER_FEE","payment":rub(-1)}));
            verified.push(issue);
        }

        for op in &mut operations {
            op["brokerAccountId"] = json!("account");
            op["state"] = json!("OPERATION_STATE_EXECUTED");
            op["date"] = json!(date);
        }
        // A broker can report accrued interest below the currency display precision.
        rows[0]["currentNkd"]["nano"] = json!(1);
        let mut bonds = rub(bond_total);
        let mut equity = rub(994 + bond_total);

        if bond_total == 1020 {
            bonds["nano"] = json!(1);
            equity["nano"] = json!(1);
        }
        let window = ObservationWindow {
            started_at: 20.into(),
            received_at: 21.into(),
        };
        let inventory = decode(
            "account",
            json!({"accountId":"account","money":[rub(994)],"securities":securities}),
            json!({"accountId":"account","positions":rows,"totalAmountShares":rub(0),
                "totalAmountEtf":rub(0),"totalAmountCurrencies":rub(994),
                "totalAmountBonds":bonds,"totalAmountPortfolio":equity}),
            &verified,
            (window, window),
        )
        .unwrap();
        let replay = |ops, issues: &[VerifiedInstrument]| {
            replay_production("account", 1.into(), 19.into(), ops, &inventory, issues)
        };
        let mut history = replay(operations.clone(), &verified).unwrap();
        let mut position_only = operations.clone();
        position_only[1]
            .as_object_mut()
            .unwrap()
            .remove("instrumentUid");
        let by_position = replay(position_only.clone(), &verified).unwrap();
        assert_eq!(by_position.bond_coupons, history.bond_coupons);
        assert_eq!(by_position.cash_nanos, history.cash_nanos);
        let mut ambiguous = verified.clone();
        ambiguous[1].manifest.position_uid = "pos-A".into();
        assert!(replay(position_only, &ambiguous).is_err());

        for (uid, position) in [
            ("A", "pos-B"),
            ("unknown", "pos-A"),
            ("", "unknown"),
            ("", ""),
        ] {
            let mut changed = operations.clone();
            changed[1]["instrumentUid"] = json!(uid);
            changed[1]["positionUid"] = json!(position);
            assert!(replay(changed, &verified).is_err());
        }

        for uid in ["A", "B"] {
            history.orders.insert(
                uid.into(),
                HistoricalSpotOrder {
                    venue_order_id: VenueOrderId::from(uid),
                    request_id: format!("request-{uid}"),
                    order_type: OrderType::Limit,
                    placed_at: 9.into(),
                },
            );
        }
        let account = AccountId::from("TBANK_PRODUCTION-account");
        let currency = Currency::RUB();
        let mut event = AccountState::new(
            account,
            AccountType::Cash,
            vec![inventory.recovery_cash_balance(history.cash_nanos).unwrap()],
            vec![],
            true,
            UUID4::new(),
            22.into(),
            22.into(),
            Some(currency),
        );
        history.attach_cash_postings(&mut event).unwrap();
        history
            .attach_bond_values(&mut event, &verified, &inventory, 10, &[])
            .unwrap();
        let event: AccountState =
            serde_json::from_slice(&serde_json::to_vec(&event).unwrap()).unwrap();
        assert!(
            !event
                .info
                .as_ref()
                .unwrap()
                .contains_key(ReportedBondIncome::KEY)
        );
        let coupons = json!([{
            "operation_id":"coupon","instrument_id":"A.MOEX","ts_event":10,
            "amount_nanos":"10000000000"
        }]);
        assert_eq!(
            event.info.as_ref().unwrap().get(BOND_COUPON_INFO),
            Some(&coupons)
        );
        let positions = history
            .native_positions_for_account(account, TraderId::from("TEST-001"), &instruments)
            .unwrap();
        let mut facts = history.opening_execution_facts(account, &verified).unwrap();
        if same_trade_number {
            assert_eq!(facts[0].trade_id, facts[1].trade_id);
            assert_ne!(facts[0].instrument_id, facts[1].instrument_id);
            let mut observed = event.clone();
            facts.reverse();
            history
                .attach_bond_values(&mut observed, &verified, &inventory, 10, &facts)
                .unwrap();
            assert_eq!(observed.info, event.info);
            let duplicate = [facts[0].clone(), facts[0].clone()];
            assert!(
                history
                    .attach_bond_values(&mut observed, &verified, &inventory, 10, &duplicate)
                    .is_err()
            );
            assert_eq!(observed.info, event.info);
        }
        let pending_issue = facts[0].instrument_id;
        let mut conflicting = event.clone();
        facts[0].commission = FillCommission::Final(Money::from("1.01 RUB"));
        assert!(
            history
                .attach_bond_values(&mut conflicting, &verified, &inventory, 10, &facts)
                .is_err()
        );
        assert_eq!(conflicting.info, event.info);
        facts[0].commission = FillCommission::Unknown;
        let mut partial = event.clone();
        history
            .attach_bond_values(&mut partial, &verified, &inventory, 10, &facts)
            .unwrap();

        for position in &positions {
            assert_eq!(
                ReportedBondValuation::resolve(&partial, position, 25.into()).is_some(),
                position.instrument_id != pending_issue
            );
        }
        let prior = partial.info.clone();
        facts[0].ts_event = 11.into();
        assert!(
            history
                .attach_bond_values(&mut partial, &verified, &inventory, 10, &facts)
                .is_err()
        );
        assert_eq!(partial.info, prior);
        let values = positions
            .iter()
            .map(|position| {
                let value = ReportedBondValuation::resolve(&event, position, 35.into()).unwrap();
                assert!(value.dirty_mark.is_none());
                value
            })
            .collect::<Vec<_>>();
        let mut fresh = inventory.clone();
        fresh.portfolio_window = ObservationWindow {
            started_at: 35.into(),
            received_at: 36.into(),
        };
        let mut event = event;
        let mut info = event.info.as_ref().unwrap().to_shared_map();
        let postings = json!([{"operation_id":"credit","amount_nanos":"12000000000"}]);
        let income = ReportedDividendIncome::encode(
            &event,
            positions[0].instrument_id.venue,
            [(None, 12_000_000_000)],
        )
        .unwrap();
        info.insert(DIVIDEND_INFO.to_owned(), postings.clone().into());
        event.info = Some(Params::from_shared(info.clone()));
        let mut with_income = event.clone();
        info.insert(ReportedDividendIncome::KEY.to_owned(), income.into());
        with_income.info = Some(Params::from_shared(info));
        let native = AccountAny::Cash(CashAccount::new(with_income, false, false));
        let mut changed = fresh.clone();
        changed.holdings[0].quantity += 1;
        assert!(
            renew_marks(
                &native,
                event.balances[0],
                37.into(),
                &changed,
                10,
                values.clone()
            )
            .is_err()
        );

        for mark in fresh.bond_marks.values_mut() {
            mark.dirty += 1_000_000_000;
        }
        let renewed = renew_marks(
            &native,
            event.balances[0],
            37.into(),
            &fresh,
            10,
            values.clone(),
        )
        .unwrap();
        assert_eq!(
            renewed.info.as_ref().unwrap().get(BOND_COUPON_INFO),
            Some(&coupons)
        );
        assert_eq!(
            renewed.info.as_ref().unwrap().get(DIVIDEND_INFO),
            Some(&postings)
        );
        assert_eq!(
            ReportedDividendIncome::resolve(&renewed, 38.into())
                .unwrap()
                .net,
            Money::from("12.00 RUB")
        );
        assert!(renew_marks(&native, event.balances[0], 46.into(), &fresh, 10, values).is_err());

        for position in &positions {
            let before = ReportedBondValuation::resolve(&event, position, 25.into()).unwrap();
            let after = ReportedBondValuation::resolve(&renewed, position, 38.into()).unwrap();
            assert_eq!(
                ReportedBondValuation::resolve_trades(&renewed, position, 38.into()),
                Some(Vec::new())
            );
            assert_eq!(before.realized_net, after.realized_net);
            assert_eq!(before.remaining_dirty_basis, after.remaining_dirty_basis);
            assert_eq!(
                before.dirty_mark.map(|amount| amount + 1_000_000_000),
                after.dirty_mark
            );
            assert_eq!(after.valid_until, UnixNanos::from(45));
        }
        let mut cache = Cache::new(None, None);
        cache
            .add_account(AccountAny::Cash(CashAccount::new(event, false, false)))
            .unwrap();

        for instrument in instruments.into_values() {
            cache.add_instrument(instrument).unwrap();
        }

        for position in positions {
            cache
                .add_position_without_order(&position, OmsType::Netting)
                .unwrap();
        }
        let clock = Rc::new(RefCell::new(VirtualClock::new()));
        clock.borrow_mut().set_time(25.into());
        let mut portfolio = Portfolio::new(clock, Rc::new(RefCell::new(cache)), None);
        let a = InstrumentId::from("A.MOEX");
        let b = InstrumentId::from("B.MOEX");

        assert_eq!(
            portfolio.bond_mark_values(&account),
            priced.then(|| (
                Money::from("1011 RUB"),
                Money::from_str_exact("9.000000001 RUB").unwrap()
            ))
        );
        assert_eq!(
            portfolio.bond_mark_values_for_instrument(&account, &a),
            priced.then(|| (
                Money::from("500 RUB"),
                Money::from_str_exact("4.000000001 RUB").unwrap()
            ))
        );
        assert_eq!(
            portfolio.bond_mark_values_for_instrument(&account, &b),
            priced.then(|| (Money::from("511 RUB"), Money::from("5 RUB")))
        );
        assert!(
            portfolio
                .bond_mark_values_for_instrument(&account, &InstrumentId::from("C.MOEX"))
                .is_none()
        );
        let snapshot = portfolio.build_snapshot(&account).unwrap();
        assert_eq!(snapshot.is_stale, !priced);
        assert_eq!(snapshot.realized_pnls, vec![Money::from("8 RUB")]);

        if priced {
            assert_eq!(
                snapshot.total_equity,
                vec![Money::from_str_exact("2014.000000001 RUB").unwrap()]
            );
            assert_eq!(
                snapshot.unrealized_pnls,
                vec![Money::from_str_exact("6.000000001 RUB").unwrap()]
            );
            assert_eq!(
                portfolio.mark_values(&a.venue, Some(&account))[&currency],
                Money::from_str_exact("1020.000000001 RUB").unwrap()
            );
            assert_eq!(
                portfolio.equity(&a.venue, Some(&account))[&currency],
                Money::from_str_exact("2014.000000001 RUB").unwrap()
            );
            assert_eq!(
                portfolio
                    .total_pnls(&a.venue, Some(&account), None)
                    .unwrap()[&currency],
                Money::from_str_exact("14.000000001 RUB").unwrap()
            );
        } else {
            assert_eq!(snapshot.unpriced_instruments, vec![a, b]);
            assert_eq!(
                portfolio.missing_price_instruments(&a.venue, Some(&account)),
                vec![a, b]
            );
        }
        assert_eq!(portfolio.realized_pnl(&a), Some(Money::from("9 RUB")));
        assert_eq!(portfolio.realized_pnl(&b), Some(Money::from("-1 RUB")));
        assert_eq!(
            portfolio.net_exposure(&a, None, Some(&account), None),
            priced.then(|| Money::from_str_exact("504.000000001 RUB").unwrap())
        );
        assert_eq!(
            portfolio.net_exposure(&b, None, Some(&account), None),
            priced.then(|| Money::from("516 RUB"))
        );
        assert_eq!(
            portfolio.total_pnl(&a),
            priced.then(|| Money::from_str_exact("12.000000001 RUB").unwrap())
        );
        assert_eq!(
            portfolio.total_pnl(&b),
            priced.then(|| Money::from("2 RUB"))
        );
    }
}

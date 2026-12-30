//! Confirmed RUB principal returns on reported cash accounts.

use jiff::{civil::Date, tz::TimeZone};

use super::*;

/// Account event key for broker principal payments, distinct from coupon income.
pub const BOND_PRINCIPAL_INFO: &str = "tbank.bond_principal.v1";

/// A broker cash credit reconciled against the outstanding title and repayment terms.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BondPrincipalPosting {
    pub operation_id: String,
    pub instrument_id: InstrumentId,
    pub at: UnixNanos,
    pub units: i64,
    pub amount_nanos: i128,
    pub nominal_before: Decimal,
    pub nominal_after: Decimal,
}

fn day(at: UnixNanos) -> anyhow::Result<Date> {
    Ok(Timestamp::from_nanosecond(i128::from(at.as_u64()))?
        .to_zoned(TimeZone::get("Europe/Moscow")?)
        .date())
}

impl BondPrincipalPosting {
    pub(super) fn from_operation(
        operation: Operation,
        issue: &VerifiedInstrument,
        at: UnixNanos,
        payment: i128,
        quotes: ReportedBondQuotes<'_>,
    ) -> anyhow::Result<Self> {
        let instrument_id = issue.manifest.mapping.instrument;
        let row = &issue.source["instrument"];
        let units = integer(
            operation
                .quantity
                .as_ref()
                .context("missing principal quantity")?,
        )?;
        let amount = |value: Option<Money>| value.map(|m| m.rub_nanos(true)).transpose();
        anyhow::ensure!(
            issue.manifest.family == InstrumentFamily::Bond
                && issue.manifest.mapping.lot_size == 1
                && row["indexedNominalFlag"] == false
                && row["perpetualFlag"] == false
                && crate::lifecycle::timestamp(&row["placementDate"])? <= at
                && payment > 0
                && units > 0
                && operation
                    .quantity_done
                    .as_ref()
                    .map(integer)
                    .transpose()?
                    .is_none_or(|v| v == units)
                && operation
                    .quantity_rest
                    .as_ref()
                    .map(integer)
                    .transpose()?
                    .unwrap_or_default()
                    == 0
                && amount(operation.commission)?.unwrap_or_default() == 0
                && amount(operation.accrued_int)?.unwrap_or_default() == 0
                && operation
                    .trades_info
                    .is_none_or(|trades| trades.trades.is_empty()),
            "invalid bond repayment operation"
        );
        let date = day(at)?;
        let full = operation.kind == "OPERATION_TYPE_BOND_REPAYMENT_FULL";
        let (before, after) = if row["amortizationFlag"] == true {
            let board = quotes.repayment_board(issue)?;
            anyhow::ensure!(
                at <= board.received_at(),
                "principal credit postdates the schedule observation"
            );
            let (mut face, _, _) = board
                .amortization_identity(instrument_id)
                .context("missing repayment schedule")?;
            let mut transition = None;

            for &(due, credit) in board.repayments(instrument_id)? {
                let next = face.checked_sub(credit).context("repayment overflow")?;
                if due == date {
                    transition = Some((face, next));
                    break;
                }
                face = next;
            }
            transition.context("principal payment date disagrees with ISS")?
        } else {
            anyhow::ensure!(
                full && date == day(crate::lifecycle::timestamp(&row["maturityDate"])?)?,
                "unverified redemption date"
            );
            (issue.production_bond_history_nominal()?, Decimal::ZERO)
        };
        anyhow::ensure!(
            before > after
                && after >= Decimal::ZERO
                && after.is_zero() == full
                && before
                    .checked_sub(after)
                    .and_then(|v| v.checked_mul(Decimal::from(units)))
                    == Some(Decimal::try_from_i128_with_scale(payment, 9)?),
            "principal credit conflicts with nominal reduction"
        );
        Ok(Self {
            operation_id: operation.id,
            instrument_id,
            at,
            units,
            amount_nanos: payment,
            nominal_before: before,
            nominal_after: after,
        })
    }
}

pub(super) fn reconcile(
    payments: &mut [BondPrincipalPosting],
    executions: &[HistoricalSpotExecution],
    positions: &mut HashMap<InstrumentId, Decimal>,
) -> anyhow::Result<()> {
    if payments.is_empty() {
        return Ok(());
    }

    // Operations arrive in arbitrary order. Group by Moscow date to reject
    // ambiguous title and visit each relevant fill only once.
    let mut changes = HashMap::<_, BTreeMap<Date, i64>>::new();
    for payment in payments.iter() {
        changes.entry(payment.instrument_id).or_default();
    }

    for order in executions {
        let Some(days) = changes.get_mut(&order.instrument_id) else {
            continue;
        };

        for trade in &order.trades {
            let delta = days.entry(day(trade.at)?).or_default();
            *delta = if order.side == OrderSide::Buy {
                delta.checked_add(trade.units)
            } else {
                delta.checked_sub(trade.units)
            }
            .context("principal quantity overflow")?;
        }
    }
    payments.sort_unstable_by_key(|row| (row.instrument_id, row.at));
    let mut previous = None;
    let mut held = 0_i64;

    for payment in payments.iter() {
        let date = day(payment.at)?;
        let id = payment.instrument_id;
        anyhow::ensure!(previous != Some((id, date)), "duplicate bond repayment");
        if previous.is_none_or(|(prior, _)| prior != id) {
            held = 0;
        }
        previous = Some((id, date));
        let days = changes
            .get_mut(&id)
            .context("missing principal instrument")?;
        anyhow::ensure!(!days.contains_key(&date), "ambiguous repayment-day trade");

        while days
            .first_key_value()
            .is_some_and(|(traded, _)| *traded < date)
        {
            let (_, delta) = days.pop_first().context("missing principal movement")?;
            held = held
                .checked_add(delta)
                .context("principal quantity overflow")?;
            anyhow::ensure!(held >= 0, "short inventory before principal repayment");
        }
        anyhow::ensure!(
            held == payment.units,
            "principal quantity conflicts with custody"
        );

        if payment.nominal_after.is_zero() {
            anyhow::ensure!(
                days.is_empty() && positions.remove(&id) == Some(Decimal::from(held)),
                "redemption position mismatch"
            );
        }
    }
    payments.sort_unstable_by(|a, b| a.operation_id.cmp(&b.operation_id));
    Ok(())
}

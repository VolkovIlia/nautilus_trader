// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

//! Scope and validate non-order postings in the broker's executed operations.

use anyhow::Context;
use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    data::InstrumentClose,
    enums::InstrumentCloseType,
    reports::mass_status::OptionDelivery,
    types::{Currency, Price},
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use crate::{
    live_instruments::money,
    provider::{InstrumentFamily, VerifiedInstrument},
    tbank::integer,
};

pub(crate) const ACCOUNT_EVIDENCE: &str = "tbank.lifecycle.v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Coupon,
    VariationMarginCredit,
    VariationMarginDebit,
    OptionExpiration,
}

impl Kind {
    fn from_wire(family: InstrumentFamily, kind: &str) -> anyhow::Result<Self> {
        Ok(match (family, kind) {
            (InstrumentFamily::Bond, "OPERATION_TYPE_COUPON") => Self::Coupon,
            (InstrumentFamily::Future, "OPERATION_TYPE_ACCRUING_VARMARGIN") => {
                Self::VariationMarginCredit
            }
            (InstrumentFamily::Future, "OPERATION_TYPE_WRITING_OFF_VARMARGIN") => {
                Self::VariationMarginDebit
            }
            (InstrumentFamily::Option, "OPERATION_TYPE_OPTION_EXPIRATION") => {
                Self::OptionExpiration
            }
            _ => anyhow::bail!("unexplained account operation {kind}"),
        })
    }

    fn check_payment(self, amount: i128) -> anyhow::Result<()> {
        let valid = match self {
            Self::Coupon | Self::VariationMarginCredit => amount > 0,
            Self::VariationMarginDebit => amount < 0,
            Self::OptionExpiration => amount >= 0,
        };
        anyhow::ensure!(valid, "invalid signed T-Bank lifecycle payment");
        Ok(())
    }
}

pub(crate) struct Posting {
    pub amount_nanos: i128,
    pub evidence: Value,
    pub delivery: Option<OptionDelivery>,
}

pub(crate) fn timestamp(value: &Value) -> anyhow::Result<UnixNanos> {
    let time: jiff::Timestamp = serde_json::from_value(value.clone())?;
    try_datetime_to_unix_nanos(time)
}

pub(crate) fn posting(
    verified: &VerifiedInstrument,
    row: &Value,
    account: &str,
    opening: UnixNanos,
    observed: UnixNanos,
) -> anyhow::Result<Posting> {
    let manifest = &verified.manifest;
    let at = timestamp(&row["date"])?;
    anyhow::ensure!(
        row["brokerAccountId"] == account
            && row["state"] == "OPERATION_STATE_EXECUTED"
            && row["instrumentUid"] == manifest.mapping.uid
            && row["positionUid"]
                .as_str()
                .is_none_or(|id| id.is_empty() || id == manifest.position_uid)
            && opening < at
            && at <= observed,
        "T-Bank lifecycle operation is not in the verified account, instrument or time window"
    );
    let wire_kind = row["type"]
        .as_str()
        .context("missing account operation type")?;
    let kind = Kind::from_wire(manifest.family, wire_kind)?;
    let mut amount = money(&row["payment"], Currency::RUB())?;
    let exact = amount;
    amount.rescale(9);
    anyhow::ensure!(
        amount == exact && amount.scale() == 9,
        "inexact T-Bank lifecycle payment"
    );
    let amount_nanos = amount.mantissa();
    kind.check_payment(amount_nanos)?;

    let delivery = if kind == Kind::OptionExpiration {
        Some(option_delivery(verified, row, at, observed, exact)?)
    } else {
        None
    };
    Ok(Posting {
        amount_nanos,
        evidence: json!({
            "type": wire_kind,
            "ts_event": at,
            "amount_nanos": amount_nanos.to_string(),
            "instrument_id": manifest.mapping.instrument,
            "closed_quantity": delivery.as_ref().map(|delivery| delivery.signed_qty),
        }),
        delivery,
    })
}

fn option_delivery(
    verified: &VerifiedInstrument,
    row: &Value,
    at: UnixNanos,
    observed: UnixNanos,
    amount: Decimal,
) -> anyhow::Result<OptionDelivery> {
    // The reference expiry can be a date at midnight, while lastTradeDate has a time
    const DAY_NS: u64 = 86_400_000_000_000;

    let manifest = &verified.manifest;
    let reference = &verified.source["instrument"];
    let last_trade = timestamp(&reference["lastTradeDate"])?;
    let expiry = manifest
        .expected_expiry
        .context("missing verified option expiry")?;
    let earliest = UnixNanos::from(expiry.as_u64().saturating_sub(DAY_NS)).max(last_trade);
    anyhow::ensure!(
        earliest <= at,
        "option expiration posting is before the expiry window"
    );
    let units = integer(&row["quantityDone"])?;
    anyhow::ensure!(
        units > 0
            && units == integer(&row["quantity"])?
            && row
                .get("quantityRest")
                .map(integer)
                .transpose()?
                .unwrap_or_default()
                == 0,
        "option expiration requires a complete reported quantity"
    );
    let units = Decimal::from(units);
    let multiplier = manifest
        .expected_underlying_units
        .context("missing option multiplier")?;
    let basis = units
        .checked_mul(multiplier)
        .context("option delivery units overflow")?;
    let payout = amount
        .checked_div(basis)
        .context("invalid option delivery basis")?;
    let close_price = Price::from_decimal(payout.normalize())?;
    anyhow::ensure!(
        close_price.as_decimal().checked_mul(basis) == Some(amount),
        "option payment cannot be represented as an exact native settlement price"
    );
    Ok(OptionDelivery {
        close: InstrumentClose::new(
            manifest.mapping.instrument,
            close_price,
            InstrumentCloseType::ContractExpired,
            at,
            observed,
        ),
        signed_qty: units,
    })
}

#[cfg(test)]
mod tests {
    use rstest::rstest;

    use super::*;
    use crate::{market::MarketMapping, provider::InstrumentManifest};

    fn time(value: &str) -> UnixNanos {
        timestamp(&json!(value)).unwrap()
    }

    fn instrument(family: InstrumentFamily) -> VerifiedInstrument {
        VerifiedInstrument {
            manifest: InstrumentManifest {
                mapping: MarketMapping {
                    instrument: "TEST.MOEX".parse().unwrap(),
                    uid: "instrument".to_owned(),
                    price_precision: 2,
                    size_precision: 0,
                    lot_size: 1,
                },
                family,
                position_uid: "position".to_owned(),
                ticker: "TEST".to_owned(),
                class_code: "TEST".to_owned(),
                exchange: "MOEX".to_owned(),
                isin: None,
                expected_expiry: Some(time("2026-12-17T00:00:00Z")),
                expected_activation: None,
                expected_underlying_units: Some(Decimal::from(2)),
            },
            terms_id: "terms".to_owned(),
            min_price_increment: Decimal::new(1, 2),
            observed_at: time("2026-12-16T18:00:00Z"),
            api_trade_available: false,
            buy_available: false,
            sell_available: false,
            source: json!({"instrument": {"lastTradeDate": "2026-12-16T16:00:00Z"}}),
        }
    }

    fn operation(kind: &str, units: &str, nano: i32) -> Value {
        json!({
            "type": kind, "date": "2026-12-16T16:02:00Z",
            "brokerAccountId": "account", "instrumentUid": "instrument", "positionUid": "position",
            "state": "OPERATION_STATE_EXECUTED", "currency": "rub",
            "quantity": "3", "quantityDone": "3", "quantityRest": "0",
            "payment": {"currency": "rub", "units": units, "nano": nano},
        })
    }

    fn parse(family: InstrumentFamily, row: &Value) -> anyhow::Result<Posting> {
        let verified = instrument(family);
        posting(
            &verified,
            row,
            "account",
            time("2026-12-15T00:00:00Z"),
            verified.observed_at,
        )
    }

    #[rstest]
    #[case(
        InstrumentFamily::Bond,
        "OPERATION_TYPE_COUPON",
        "35",
        400_000_000,
        35_400_000_000
    )]
    #[case(
        InstrumentFamily::Future,
        "OPERATION_TYPE_ACCRUING_VARMARGIN",
        "12",
        500_000_000,
        12_500_000_000
    )]
    #[case(InstrumentFamily::Future, "OPERATION_TYPE_WRITING_OFF_VARMARGIN", "-12", -500_000_000, -12_500_000_000)]
    fn exact_postings(
        #[case] family: InstrumentFamily,
        #[case] kind: &str,
        #[case] units: &str,
        #[case] nano: i32,
        #[case] expected: i128,
    ) {
        let result = parse(family, &operation(kind, units, nano)).unwrap();
        assert_eq!(result.amount_nanos, expected);
        assert!(result.delivery.is_none());
    }

    #[rstest]
    #[case("brokerAccountId", json!("foreign"))]
    #[case("instrumentUid", json!("foreign"))]
    #[case("positionUid", json!("foreign"))]
    #[case("state", json!("OPERATION_STATE_PROGRESS"))]
    #[case("date", json!("2026-12-14T00:00:00Z"))]
    #[case("payment", json!({"currency": "usd", "units": "1", "nano": 0}))]
    #[case("payment", json!({"currency": "rub", "units": "1", "nano": 0}))]
    fn rejects_unverified_margin_debit(#[case] field: &str, #[case] value: Value) {
        let mut row = operation("OPERATION_TYPE_WRITING_OFF_VARMARGIN", "-1", 0);
        row[field] = value;
        assert!(parse(InstrumentFamily::Future, &row).is_err());
    }

    #[rstest]
    #[case("0", Decimal::ZERO)]
    #[case("21", Decimal::new(35, 1))]
    fn converts_confirmed_option_payment(#[case] amount: &str, #[case] expected_price: Decimal) {
        let row = operation("OPERATION_TYPE_OPTION_EXPIRATION", amount, 0);
        let delivery = parse(InstrumentFamily::Option, &row)
            .unwrap()
            .delivery
            .unwrap();
        assert_eq!(delivery.close.close_price.as_decimal(), expected_price);
        assert_eq!(delivery.signed_qty, Decimal::from(3));
    }

    #[rstest]
    #[case("quantityDone", json!("1"))]
    #[case("quantityRest", json!("1"))]
    #[case("date", json!("2026-12-16T15:59:59Z"))]
    #[case("type", json!("OPERATION_TYPE_FUTURE_EXPIRATION"))]
    #[case("payment", json!({"currency": "rub", "units": "1", "nano": 0}))]
    fn rejects_incomplete_or_inexact_option_delivery(#[case] field: &str, #[case] value: Value) {
        let mut row = operation("OPERATION_TYPE_OPTION_EXPIRATION", "21", 0);
        row[field] = value;
        assert!(parse(InstrumentFamily::Option, &row).is_err());
    }
}

// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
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
use nautilus_common::clients::ClientConnectionIssue;
use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    data::InstrumentClose,
    enums::InstrumentCloseType,
    reports::mass_status::OptionDelivery,
    types::{Currency, Price},
};
use rust_decimal::Decimal;
use serde::Deserialize;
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
            (
                InstrumentFamily::Option,
                "OPERATION_TYPE_INPUT_SECURITIES" | "OPERATION_TYPE_OUTPUT_SECURITIES",
            ) => anyhow::bail!(ClientConnectionIssue::UnverifiedOptionTransfer),
            _ => anyhow::bail!(ClientConnectionIssue::UnrecognizedAccountOperation),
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

// The sandbox can post variation margin to the account without naming
// a contract. Require the explicit cash-only wire shape. Partial identities
// and malformed instrument rows must never take this path.
fn account_margin(row: &Value) -> anyhow::Result<()> {
    anyhow::ensure!(
        row["instrumentKind"] == "INSTRUMENT_TYPE_UNSPECIFIED"
            && [
                "instrumentUid",
                "positionUid",
                "assetUid",
                "figi",
                "instrumentType",
                "ticker",
                "classCode",
                "parentOperationId"
            ]
            .iter()
            .all(|key| row[*key] == "")
            && integer(&row["quantity"])? == 0
            && integer(&row["quantityDone"])? == 0
            && integer(&row["quantityRest"])? == 0
            && row["childOperations"].as_array().is_some_and(Vec::is_empty)
            && row.get("tradesInfo").is_none()
            && money(&row["price"], Currency::RUB())?.is_zero()
            && row["commission"]["currency"] == ""
            && integer(&row["commission"]["units"])? == 0
            && integer(&row["commission"]["nano"])? == 0,
        "invalid account variation margin posting"
    );
    Ok(())
}

pub(crate) fn posting(
    verified: &VerifiedInstrument,
    row: &Value,
    account: &str,
    opening: UnixNanos,
    observed: UnixNanos,
    first_fill: Option<UnixNanos>,
) -> anyhow::Result<Posting> {
    let manifest = &verified.manifest;
    let at = timestamp(&row["date"])?;
    anyhow::ensure!(
        row["brokerAccountId"] == account
            && row["state"] == "OPERATION_STATE_EXECUTED"
            && opening < at
            && at <= observed,
        "T-Bank lifecycle operation is not in the verified account, instrument or time window"
    );
    let wire_kind = row["type"]
        .as_str()
        .context("missing account operation type")?;
    let kind = Kind::from_wire(manifest.family, wire_kind)?;
    // Class recovery starts from a verified flat account. An instrument
    // identifier cannot establish exposure before the first execution.
    anyhow::ensure!(
        first_fill.is_some_and(|fill| fill <= at),
        "class lifecycle posting without a preceding execution"
    );
    let instrument = if row["instrumentUid"] == ""
        && matches!(
            kind,
            Kind::VariationMarginCredit | Kind::VariationMarginDebit
        ) {
        account_margin(row)?;
        None
    } else {
        anyhow::ensure!(
            row["instrumentUid"] == manifest.mapping.uid
                && row
                    .get("positionUid")
                    .is_none_or(|id| id == "" || id == manifest.position_uid.as_str()),
            "T-Bank lifecycle instrument identity mismatch"
        );
        crate::accounts::ListingEvidence::deserialize(row)?.check(verified)?;
        Some(manifest.mapping.instrument)
    };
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
            "instrument_id": instrument,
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

    anyhow::ensure!(
        row.get("tradesInfo").is_none()
            && row
                .get("childOperations")
                .is_none_or(|rows| rows.as_array().is_some_and(Vec::is_empty)),
        "option expiration contains additional executions or operations"
    );

    if let Some(fee) = row.get("commission") {
        anyhow::ensure!(
            fee["currency"]
                .as_str()
                .is_some_and(|code| code.is_empty() || code.eq_ignore_ascii_case("rub"))
                && integer(&fee["units"])? == 0
                && fee
                    .get("nano")
                    .map(integer)
                    .transpose()?
                    .unwrap_or_default()
                    == 0,
            "ambiguous option expiration commission"
        );
    }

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
            Some(time("2026-12-16T12:00:00Z")),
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
    #[case(InstrumentFamily::Bond, "OPERATION_TYPE_COUPON", "35")]
    #[case(InstrumentFamily::Future, "OPERATION_TYPE_ACCRUING_VARMARGIN", "12")]
    #[case(
        InstrumentFamily::Future,
        "OPERATION_TYPE_WRITING_OFF_VARMARGIN",
        "-12"
    )]
    #[case(InstrumentFamily::Option, "OPERATION_TYPE_OPTION_EXPIRATION", "21")]
    fn flat_opening_requires_a_fill_before_instrument_postings(
        #[case] family: InstrumentFamily,
        #[case] kind: &str,
        #[case] amount: &str,
        #[values(
            None,
            Some("2026-12-16T16:02:00.000000001Z"),
            Some("2026-12-16T16:02:00Z")
        )]
        first: Option<&str>,
    ) {
        let row = operation(kind, amount, 0);
        let verified = instrument(family);
        let result = posting(
            &verified,
            &row,
            "account",
            time("2026-12-15T00:00:00Z"),
            verified.observed_at,
            first.map(time),
        );
        assert_eq!(result.is_ok(), first == Some("2026-12-16T16:02:00Z"));
    }

    #[rstest]
    #[case("OPERATION_TYPE_WRITING_OFF_VARMARGIN", "-25", -25_000_000_000)]
    #[case("OPERATION_TYPE_ACCRUING_VARMARGIN", "25", 25_000_000_000)]
    fn account_margin_never_invents_a_contract(
        #[case] kind: &str,
        #[case] amount: &str,
        #[case] nanos: i128,
    ) {
        let mut row = operation(kind, amount, 0);
        for key in [
            "instrumentUid",
            "positionUid",
            "assetUid",
            "figi",
            "instrumentType",
            "ticker",
            "classCode",
            "parentOperationId",
        ] {
            row[key] = json!("");
        }
        row["quantity"] = json!("0");
        row["quantityDone"] = json!("0");
        row["instrumentKind"] = json!("INSTRUMENT_TYPE_UNSPECIFIED");
        row["price"] = json!({"currency":"rub","units":"0","nano":0});
        row["commission"] = json!({"currency":"","units":"0","nano":0});
        row["childOperations"] = json!([]);
        let verified = instrument(InstrumentFamily::Future);
        let parse_account = |row: &Value, first| {
            posting(
                &verified,
                row,
                "account",
                time("2026-12-15T00:00:00Z"),
                verified.observed_at,
                first,
            )
        };
        let first = Some(time("2026-12-16T12:00:00Z"));
        let result = parse_account(&row, first).unwrap();
        assert_eq!(result.amount_nanos, nanos);
        assert!(result.evidence["instrument_id"].is_null());
        assert!(result.delivery.is_none());
        assert!(parse_account(&row, None).is_err());
        assert!(parse_account(&row, Some(verified.observed_at)).is_err());

        for (field, value) in [
            ("positionUid", json!("foreign")),
            ("ticker", json!("MXZ6")),
            ("instrumentUid", Value::Null),
            ("quantityDone", json!("1")),
            ("brokerAccountId", json!("foreign")),
            ("instrumentKind", json!("INSTRUMENT_TYPE_FUTURES")),
            ("tradesInfo", json!({"trades": []})),
            ("childOperations", json!([{}])),
            ("commission", json!({"currency":"","units":"0","nano":1})),
        ] {
            let mut other = row.clone();
            other[field] = value;
            assert!(parse_account(&other, first).is_err(), "{field}");
        }
    }

    #[rstest]
    #[case("brokerAccountId", json!("foreign"))]
    #[case("instrumentUid", json!("foreign"))]
    #[case("positionUid", json!("foreign"))]
    #[case("classCode", json!("TQBR"))]
    #[case("ticker", json!("SBER"))]
    #[case("instrumentType", json!("share"))]
    #[case("figi", json!("other"))]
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
    #[case("OPERATION_TYPE_INPUT_SECURITIES")]
    #[case("OPERATION_TYPE_OUTPUT_SECURITIES")]
    fn option_transfers_after_expiry_cannot_confirm_zero_delivery(#[case] kind: &str) {
        use nautilus_model::identifiers::ClientId;

        let mut row = operation(kind, "0", 0);
        row["date"] = json!("2026-12-18T02:00:00.456352Z");
        let result = posting(
            &instrument(InstrumentFamily::Option),
            &row,
            "account",
            time("2026-12-15T00:00:00Z"),
            time("2026-12-20T15:00:00Z"),
            Some(time("2026-12-16T10:00:00Z")),
        );
        let Err(e) = result else {
            panic!("a securities transfer must not settle an option");
        };
        let e = e.context("private account details");
        assert_eq!(
            ClientConnectionIssue::describe_failure(ClientId::from("TEST"), &e),
            "TEST (securities transfer cannot verify option expiration)"
        );
    }

    #[rstest]
    fn unknown_lifecycle_operation_does_not_expose_provider_text() {
        let row = operation("untrusted provider text", "0", 0);
        let Err(e) = parse(InstrumentFamily::Option, &row) else {
            panic!("unexpected lifecycle operation was accepted");
        };
        assert_eq!(
            e.downcast_ref::<ClientConnectionIssue>(),
            Some(&ClientConnectionIssue::UnrecognizedAccountOperation)
        );
        assert!(!format!("{e:#}").contains("untrusted provider text"));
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
        let mut explicit = row;
        explicit["commission"] = json!({"currency":"","units":"0","nano":0});
        explicit["childOperations"] = json!([]);
        let posting = parse(InstrumentFamily::Option, &explicit).unwrap();
        assert_eq!(
            posting.amount_nanos,
            amount.parse::<i128>().unwrap() * 1_000_000_000
        );
        assert_eq!(
            posting.delivery.unwrap().close.close_price.as_decimal(),
            expected_price
        );
    }

    #[rstest]
    #[case("commission", json!({"currency":"rub","units":"0","nano":-1}))]
    #[case("commission", json!({"currency":"usd","units":"0"}))]
    #[case("childOperations", json!([{}]))]
    #[case("tradesInfo", json!({"trades":[]}))]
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

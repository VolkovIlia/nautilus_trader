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

//! Narrow v1 compatibility boundary for sourced MOEX terms.
//! This is a calculator, not an evidence authenticator or event processor.

use anyhow::Context;
use rust_decimal::Decimal;
use serde::Deserialize;

use super::{DayCount, MarginKind, MarginRates, MoneyTerms, QuantityUnit, QuoteConvention, Side};
use crate::types::Currency;

#[derive(Deserialize)]
struct Publication {
    version: u32,
    instrument_id: String,
    asset: String,
    financial_profile: String,
    currency: String,
    quotation_unit: String,
    lot_size: String,
    quantity_increment: String,
    price_increment: String,
    effective_from_ns: Option<u64>,
    effective_to_ns: Option<u64>,
    available_at_ns: u64,
    source: Source,
    economics: Economics,
}

#[derive(Deserialize)]
struct Source {
    content_sha256: String,
}

#[derive(Deserialize)]
struct Economics {
    quote_nominal: Option<String>,
    base_currency: Option<String>,
    nominal: Option<String>,
    nominal_currency: Option<String>,
    nominal_fx: Option<String>,
    tick_value: Option<String>,
    initial_margin_buy: Option<String>,
    initial_margin_sell: Option<String>,
    maintenance_margin_buy: Option<String>,
    maintenance_margin_sell: Option<String>,
    accrued_interest: Option<String>,
    accrued_on: Option<String>,
    coupon_kind: Option<String>,
    coupon_rate: Option<String>,
    coupon_start: Option<String>,
    coupon_end: Option<String>,
    day_count: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    instrument_id: String,
    effective_at_ns: u64,
    available_at_ns: u64,
    quantity: String,
    unit: String,
    operation: String,
    price: Option<String>,
    accrual_date: Option<String>,
    side: Option<String>,
    kind: Option<String>,
}

fn decimal(text: &str) -> anyhow::Result<Decimal> {
    Ok(Decimal::from_str_exact(text)?)
}

fn optional(value: Option<&str>) -> anyhow::Result<Option<Decimal>> {
    value.map(decimal).transpose()
}

fn required(value: Option<&str>, name: &str) -> anyhow::Result<Decimal> {
    decimal(value.with_context(|| format!("missing {name}"))?)
}

impl Publication {
    fn money(&self) -> anyhow::Result<MoneyTerms> {
        anyhow::ensure!(
            self.version == 1 && self.financial_profile == format!("moex.v1.{}", self.asset),
            "unsupported financial profile"
        );
        let currency: Currency = self.currency.parse()?;
        let e = &self.economics;
        let quotation = match (self.asset.as_str(), self.quotation_unit.as_str()) {
            ("share" | "fund" | "option" | "bond", "currency_per_unit") => {
                QuoteConvention::CurrencyPerUnit
            }
            ("fx", "currency_per_quote_nominal") => {
                let _: Currency = e
                    .base_currency
                    .as_deref()
                    .context("missing base currency")?
                    .parse()?;
                QuoteConvention::CurrencyPerQuoteNominal {
                    quote_nominal: required(e.quote_nominal.as_deref(), "quote_nominal")?,
                }
            }
            ("bond", "clean_percent") => QuoteConvention::CleanPercent {
                nominal: required(e.nominal.as_deref(), "nominal")?,
                nominal_currency: e
                    .nominal_currency
                    .as_deref()
                    .context("missing nominal currency")?
                    .parse()?,
                nominal_fx: optional(e.nominal_fx.as_deref())?,
            },
            ("future" | "option", "points") => QuoteConvention::Points {
                tick_value: required(e.tick_value.as_deref(), "tick_value")?,
            },
            _ => anyhow::bail!("unsupported asset/quotation combination"),
        };
        let result = MoneyTerms {
            currency,
            lot_size: decimal(&self.lot_size)?,
            quantity_increment: decimal(&self.quantity_increment)?,
            price_increment: decimal(&self.price_increment)?,
            quotation,
            margin: MarginRates {
                initial_buy: optional(e.initial_margin_buy.as_deref())?,
                initial_sell: optional(e.initial_margin_sell.as_deref())?,
                maintenance_buy: optional(e.maintenance_margin_buy.as_deref())?,
                maintenance_sell: optional(e.maintenance_margin_sell.as_deref())?,
            },
        };
        result.validate()?;
        Ok(result)
    }

    fn admit(&self, request: &Request) -> anyhow::Result<QuantityUnit> {
        anyhow::ensure!(
            self.instrument_id == request.instrument_id,
            "instrument mismatch"
        );
        let _: crate::identifiers::InstrumentId = self.instrument_id.parse()?;
        anyhow::ensure!(
            self.source.content_sha256.len() == 64
                && self
                    .source
                    .content_sha256
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c)),
            "invalid source digest"
        );
        anyhow::ensure!(
            self.effective_from_ns
                .is_some_and(|start| start <= request.effective_at_ns)
                && self
                    .effective_to_ns
                    .is_none_or(|end| request.effective_at_ns < end)
                && self.available_at_ns <= request.available_at_ns,
            "terms are not visible in requested window"
        );
        let native_unit = match self.asset.as_str() {
            "fx" => "base_currency_units",
            "future" | "option" => "contracts",
            "share" | "fund" | "bond" => "security_units",
            _ => anyhow::bail!("unsupported asset"),
        };

        if request.unit == "lots" {
            Ok(QuantityUnit::Lots)
        } else {
            anyhow::ensure!(request.unit == native_unit, "quantity unit mismatch");
            Ok(QuantityUnit::Native)
        }
    }
}

/// Evaluates one read-only monetary operation from a v1 terms publication.
/// Returns integer nanounits in that record's currency; never writes cash.
///
/// The caller must select the correct version and authenticate its retained
/// bytes; the source digest is validated structurally, not cryptographically.
///
/// # Errors
/// Returns an error if it encounters malformed or invisible terms, unsupported requests and
/// inexact amounts.
pub fn calculate_published_terms(terms_json: &str, request_json: &str) -> anyhow::Result<i128> {
    anyhow::ensure!(
        terms_json.len() <= 1_048_576 && request_json.len() <= 65_536,
        "request too large"
    );
    let terms: Publication = serde_json::from_str(terms_json)?;
    let request: Request = serde_json::from_str(request_json)?;
    let unit = terms.admit(&request)?;
    let money = terms.money()?;
    let quantity = decimal(&request.quantity)?;
    let amount = match request.operation.as_str() {
        "consideration" => {
            anyhow::ensure!(
                request.accrual_date.is_none() && request.side.is_none() && request.kind.is_none(),
                "unexpected consideration arguments"
            );
            money.consideration(required(request.price.as_deref(), "price")?, quantity, unit)?
        }
        "dirty_bond" => {
            anyhow::ensure!(
                request.side.is_none() && request.kind.is_none(),
                "unexpected bond arguments"
            );
            let accrual_date = request
                .accrual_date
                .as_deref()
                .context("missing accrual date")?;
            let on: jiff::civil::Date = accrual_date.parse()?;
            let price = required(request.price.as_deref(), "price")?;
            let e = &terms.economics;
            if e.accrued_on.as_deref() == Some(accrual_date) && e.accrued_interest.is_some() {
                let accrued = required(e.accrued_interest.as_deref(), "accrued_interest")?;
                money
                    .bond_consideration(price, quantity, unit, accrued)?
                    .dirty()?
            } else {
                anyhow::ensure!(
                    e.coupon_kind.as_deref() == Some("fixed"),
                    "published ACI is required for a non-fixed coupon"
                );
                let convention = match e.day_count.as_deref() {
                    Some("ACT/365F") => DayCount::Actual365Fixed,
                    Some("ACT/360") => DayCount::Actual360,
                    Some("30E/360") => DayCount::ThirtyEuropean360,
                    _ => anyhow::bail!("unsupported or missing day count"),
                };
                let start = e
                    .coupon_start
                    .as_deref()
                    .context("missing coupon start")?
                    .parse()?;
                let end = e
                    .coupon_end
                    .as_deref()
                    .context("missing coupon end")?
                    .parse()?;
                let rate = required(e.coupon_rate.as_deref(), "coupon_rate")?;
                let clean = money.consideration(price, quantity, unit)?;
                let accrued =
                    money.fixed_accrual(quantity, unit, rate, convention, start, on, end)?;
                clean.checked_add(accrued)?
            }
        }
        "margin" => {
            anyhow::ensure!(
                request.price.is_none() && request.accrual_date.is_none(),
                "unexpected margin arguments"
            );
            let side = match request.side.as_deref().context("missing side")? {
                "buy" => Side::Buy,
                "sell" => Side::Sell,
                _ => anyhow::bail!("invalid side"),
            };
            let kind = match request.kind.as_deref().context("missing margin kind")? {
                "initial" => MarginKind::Initial,
                "maintenance" => MarginKind::Maintenance,
                _ => anyhow::bail!("invalid margin kind"),
            };
            anyhow::ensure!(
                matches!(terms.asset.as_str(), "future" | "option")
                    || (kind == MarginKind::Maintenance
                        && matches!(terms.asset.as_str(), "share" | "fund" | "fx")),
                "unsupported margin operation"
            );
            money.margin(side, kind, quantity, unit)?
        }
        _ => anyhow::bail!("unsupported calculation operation"),
    };
    Ok(amount.amount_nanos)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TERMS: &str = r#"{
        "version":1,"instrument_id":"TEST.MOEX","asset":"share",
        "financial_profile":"moex.v1.share","currency":"RUB",
        "quotation_unit":"currency_per_unit","lot_size":"10",
        "quantity_increment":"1","price_increment":"0.01",
        "effective_from_ns":10,"effective_to_ns":100,"available_at_ns":5,
        "source":{"content_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"},
        "economics":{}
    }"#;

    #[rstest::rstest]
    fn publication_boundary_accepts_exact_strings_and_rejects_future_data() {
        let request = r#"{"instrument_id":"TEST.MOEX","effective_at_ns":20,
            "available_at_ns":5,"quantity":"132","unit":"lots",
            "operation":"consideration","price":"23.72"}"#;
        assert_eq!(
            calculate_published_terms(TERMS, request).unwrap(),
            31_310_400_000_000
        );
        assert!(
            calculate_published_terms(
                TERMS,
                &request.replace("\"available_at_ns\":5", "\"available_at_ns\":4")
            )
            .is_err()
        );
        assert!(calculate_published_terms(TERMS, &request.replace("\"132\"", "132")).is_err());
    }
}

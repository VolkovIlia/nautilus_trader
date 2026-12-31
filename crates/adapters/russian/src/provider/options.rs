//! Premium estimates for cash-settled T-Bank options.

use std::time::Duration;

use anyhow::Context;
use nautilus_core::{Params, UnixNanos};
use nautilus_model::{
    data::{
        BlackScholesGreeksResult,
        greeks::{OPTION_PRICING_YEAR, imply_vol_and_greeks_checked},
    },
    enums::{AssetClass, ExerciseStyle, OptionKind, OrderSide},
    financial::{DatedTerms, MoneyTerms, QuantityUnit, QuoteConvention},
    identifiers::InstrumentId,
    instruments::{InstrumentAny, OptionContract},
    types::{Currency, Money},
};
use rust_decimal::{Decimal, prelude::ToPrimitive};
use serde_json::{Value, json};

use super::{
    DerivativeTradingWindow, InstrumentFamily, InstrumentManifest, TBankInstrumentUniverse,
    VerifiedInstrument, derivative_price::DerivativePrice,
};
use crate::{
    live_instruments::money,
    moex::{MoexContractSnapshot, MoexOptionDescription},
    orders::PreparedOrder,
    production_cash::{OrderFunding, ProductionOrderPreviewRequest},
    tbank::{Environment, TBankClient, integer},
};

/// Contract economics and the selected broker environment's actual estimate.
/// Cash flow is signed from the account perspective, including fees.
#[derive(Clone, Copy, Debug)]
pub struct OptionOrderPremium {
    pub contract_premium: Money,
    pub broker_premium: Money,
    pub commission: Money,
    pub cash_flow: Money,
}

pub(crate) fn premium_terms(
    manifest: &InstrumentManifest,
    mut money: MoneyTerms,
) -> anyhow::Result<MoneyTerms> {
    anyhow::ensure!(
        manifest.family == InstrumentFamily::Option
            && matches!(money.quotation, QuoteConvention::CurrencyPerUnit),
        "expected per-unit option quote"
    );
    let multiplier = manifest
        .expected_underlying_units
        .filter(|size| *size > Decimal::ZERO)
        .context("missing option multiplier")?;
    let tick_value = money.premium_option_tick(multiplier)?;
    money.quotation = QuoteConvention::Points { tick_value };
    money.validate()?;
    Ok(money)
}

impl TBankInstrumentUniverse {
    /// Verify a premium option against its ISS card and return the ROPD listing flag.
    /// This checks the issue identity even when the exchange no longer lists it.
    /// It does not validate the current tick value or grant order entry.
    ///
    /// # Errors
    /// Returns an error if the evidence is stale or the terms or dates conflict.
    pub fn verify_option_description(
        &self,
        card: &MoexOptionDescription,
        as_of: UnixNanos,
        max_reference_age_ns: u64,
    ) -> anyhow::Result<bool> {
        let (start, _) = card.coverage(as_of)?;
        let id = card.instrument_id;
        let source = self
            .derivative_source(id)?
            .context("missing retained option listing")?;
        let (item, book) = self.archived_contract(source)?;
        let window = DerivativeTradingWindow::from_listing(&item.source["instrument"])?;
        let zone = jiff::tz::TimeZone::get("Europe/Moscow")?;
        let first = window.first_trade.to_datetime_utc().to_zoned(zone.clone());
        let last = window.last_trade.to_datetime_utc().to_zoned(zone);
        anyhow::ensure!(
            item.manifest.family == InstrumentFamily::Option
                && item.manifest.mapping.instrument == id
                && item.manifest.mapping.lot_size == 1
                && item.observed_at <= as_of
                && max_reference_age_ns > 0
                && as_of.as_u64() - item.observed_at.min(card.ts_init).as_u64()
                    <= max_reference_age_ns,
            "stale or invalid option reference"
        );
        let definition = crate::live_instruments::definition(&item, &book, None)?;
        let InstrumentAny::OptionContract(leg) = definition.instrument else {
            anyhow::bail!("expected an option contract");
        };
        let direction = match leg.option_kind {
            OptionKind::Call => "C",
            OptionKind::Put => "P",
        };
        anyhow::ensure!(
            first.date() == start
                && last.date().to_string() == card.last_trade_date
                && last.time() == card.expiration_time.parse::<jiff::civil::Time>()?
                && window.last_trade <= window.expiry
                && leg.underlying.as_str() == card.underlying_asset
                && leg.strike_price.as_decimal() == card.strike
                && leg.multiplier.as_decimal() == card.contract_lot
                && card.option_type == direction
                && leg.exercise_style == Some(ExerciseStyle::European)
                && leg.strike_currency == Currency::RUB()
                && leg.quote_currency == Currency::RUB()
                && leg.settlement_currency == Currency::RUB(),
            "ROPD security card conflicts with broker listing"
        );
        Ok(card.is_traded)
    }

    /// Rebuild a premium option from a retained T-Bank listing and a fresh ROPD
    /// snapshot. The broker supplies payment and exercise terms. ROPD confirms
    /// the trading date, underlying, strike, direction and both tick amounts.
    ///
    /// # Errors
    /// Returns an error if either listing is unavailable, expired or inconsistent.
    pub fn load_confirmed_option(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of: UnixNanos,
        max_reference_age_ns: u64,
    ) -> anyhow::Result<OptionContract> {
        let id = snapshot.instrument_id;
        let source = self
            .derivative_source(id)?
            .context("missing retained option listing")?;
        let (item, book) = self.archived_contract(source)?;
        let window = DerivativeTradingWindow::from_listing(&item.source["instrument"])?;
        let last = jiff::Timestamp::from_nanosecond(i128::from(window.last_trade.as_u64()))?
            .to_zoned(jiff::tz::TimeZone::get("Europe/Moscow")?)
            .date();
        anyhow::ensure!(
            item.manifest.family == InstrumentFamily::Option
                && item.manifest.mapping.instrument == id
                && item.manifest.mapping.lot_size == 1
                && snapshot.board == "ROPD"
                && id.to_string().ends_with("-SPBOPT.MOEX")
                && snapshot.last_trade_date == last.to_string()
                && window.contains(as_of),
            "ROPD listing or trading window mismatch"
        );
        anyhow::ensure!(
            snapshot.ts_event == snapshot.ts_init
                && !snapshot.ts_init.is_zero()
                && item.observed_at <= as_of
                && snapshot.ts_init <= as_of
                && max_reference_age_ns > 0
                && as_of.as_u64() - item.observed_at.min(snapshot.ts_init).as_u64()
                    <= max_reference_age_ns
                && snapshot.source_sha256.len() == 64
                && snapshot
                    .source_sha256
                    .bytes()
                    .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
            "stale or invalid ROPD reference"
        );
        let definition = crate::live_instruments::definition(&item, &book, None)?;
        let InstrumentAny::OptionContract(mut leg) = definition.instrument else {
            anyhow::bail!("expected an option contract");
        };
        let direction = match leg.option_kind {
            OptionKind::Call => "C",
            OptionKind::Put => "P",
        };
        anyhow::ensure!(
            leg.quote_currency == Currency::RUB()
                && leg.strike_currency == Currency::RUB()
                && leg.settlement_currency == Currency::RUB()
                && snapshot.option_type.as_deref() == Some(direction)
                && snapshot.underlying_asset.as_deref() == Some(leg.underlying.as_str())
                && snapshot.strike == Some(leg.strike_price.as_decimal()),
            "ROPD option economics mismatch"
        );
        let terms = book.resolve(id, as_of, as_of)?;
        let premium = premium_terms(&item.manifest, terms.money)?;
        anyhow::ensure!(
            snapshot.min_step == premium.price_increment
                && premium.quotation
                    == QuoteConvention::Points {
                        tick_value: snapshot.step_price
                    },
            "ROPD premium grid mismatch"
        );
        leg.ts_init = as_of;
        leg.info = Some(Params::new(
            [
                (
                    "moex_ropd_source_sha256".to_owned(),
                    json!(snapshot.source_sha256),
                ),
                (
                    "moex_ropd_received_ns".to_owned(),
                    json!(snapshot.ts_init.as_u64()),
                ),
                (
                    "moex_ropd_last_trade_date".to_owned(),
                    json!(snapshot.last_trade_date),
                ),
                (
                    "moex_ropd_step_price".to_owned(),
                    json!(snapshot.step_price.normalize().to_string()),
                ),
            ]
            .into_iter()
            .chain(
                leg.info
                    .iter()
                    .flat_map(Params::borrowed_entries)
                    .map(|(key, value)| (key.clone(), value.clone())),
            )
            .collect(),
        ));
        Ok(leg)
    }

    /// Reprice an observed premium per underlying share using the selected contract.
    ///
    /// This retrospective scenario uses the retained listing and explicit annual rates.
    /// The valuation time determines the remaining term. It does not assert that
    /// either the listing or the supplied prices were available for trading then.
    /// The result is per share, before applying the contract multiplier.
    ///
    /// # Errors
    /// Returns an error if the underlying, contract, time or pricing inputs are invalid.
    pub fn equity_option_mark_greeks(
        &self,
        id: InstrumentId,
        valuation: UnixNanos,
        spot: Decimal,
        premium: Decimal,
        rate: f64,
        dividend_yield: f64,
    ) -> anyhow::Result<(OptionContract, BlackScholesGreeksResult)> {
        let underlying = self.derivative_underlying_id(id)?;
        let asset = self.manifest(&underlying)?;
        let window = self
            .derivative_trading_window(id)?
            .context("missing option lifecycle")?;
        let mut publications = self.book.publications(underlying).peekable();
        anyhow::ensure!(
            self.manifest(&id)?.family == InstrumentFamily::Option
                && asset.family == InstrumentFamily::Share
                && window.contains(valuation)
                && publications.peek().is_some()
                && publications.all(|terms| terms.money.currency == Currency::RUB()),
            "expected a RUB share option within its trading window"
        );
        let source = self
            .derivative_source(id)?
            .context("missing option listing")?;
        let (item, book) = self.archived_contract(source)?;
        let definition = crate::live_instruments::definition(&item, &book, None)?;
        let InstrumentAny::OptionContract(mut leg) = definition.instrument else {
            anyhow::bail!("expected an option contract");
        };
        anyhow::ensure!(
            leg.id == id
                && leg.asset_class == AssetClass::Equity
                && leg.underlying.as_str() == asset.ticker
                && leg.exercise_style == Some(ExerciseStyle::European)
                && leg.quote_currency == Currency::RUB()
                && leg.strike_currency == Currency::RUB()
                && leg.settlement_currency == Currency::RUB(),
            "expected a European RUB premium option on the selected share"
        );
        leg.underlying_instrument_id = Some(underlying);
        let years = (window.expiry - valuation).as_secs_f64() / OPTION_PRICING_YEAR.as_secs_f64();
        let result = imply_vol_and_greeks_checked(
            spot.to_f64().context("invalid underlying price")?,
            rate,
            rate - dividend_yield,
            leg.option_kind == OptionKind::Call,
            leg.strike_price
                .as_decimal()
                .to_f64()
                .context("invalid strike")?,
            years,
            premium.to_f64().context("invalid option price")?,
            1.0,
            None,
        )?;
        Ok((leg, result))
    }

    /// Return premium option publications for native risk, valuation and backtests.
    /// Contract quantities stay in native units. The monetary tick includes the
    /// underlying multiplier exactly once. Original observation dates are retained.
    ///
    /// # Errors
    /// Returns an error if the premium quotation or multiplier is invalid.
    pub fn option_premium_terms(&self) -> anyhow::Result<Vec<DatedTerms>> {
        let mut result = Vec::new();

        for mut terms in self.book.ordered_versions() {
            if let Some(&index) = self.positions.get(&terms.instrument)
                && self.manifests[index].family == InstrumentFamily::Option
            {
                terms.money = premium_terms(&self.manifests[index], terms.money)?;
                result.push(terms);
            }
        }
        Ok(result)
    }
}

impl TBankClient {
    /// Estimate a premium-style option limit for the full number of lots.
    /// No wallet, position ownership or order permission is inferred.
    ///
    /// # Errors
    /// Returns an error if terms, amounts, account access or observation times disagree.
    pub async fn option_order_premium(
        &self,
        account: &str,
        provider: &TBankInstrumentUniverse,
        request: &ProductionOrderPreviewRequest,
        max_age_ns: u64,
    ) -> anyhow::Result<OptionOrderPremium> {
        self.scoped_account(account)?;
        let manifest = provider.manifest(&request.instrument_id)?;
        anyhow::ensure!(
            manifest.family == InstrumentFamily::Option
                && request.funding == OrderFunding::OwnFunds
                && (1..=120_000_000_000).contains(&max_age_ns),
            "expected an option premium request with a bounded observation budget"
        );
        let units = request
            .lots
            .checked_mul(i64::from(manifest.mapping.lot_size))
            .filter(|qty| *qty > 0)
            .context("invalid option lot count")?;
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let quote = DerivativePrice::prepare(
                self, account, provider, manifest, request, units, max_age_ns,
            )
            .await?;
            let estimate = self
                .estimate_option_premium(&quote.order, quote.order.lots(), &quote.item, quote.terms)
                .await?;
            quote.confirm(self, provider, max_age_ns).await?;
            Ok(estimate)
        })
        .await
        .context("option premium estimate timed out")?
    }

    pub(crate) async fn estimate_option_premium(
        &self,
        order: &PreparedOrder,
        lots: i64,
        item: &VerifiedInstrument,
        terms: &DatedTerms,
    ) -> anyhow::Result<OptionOrderPremium> {
        let response = self.derivative_order_price(order, lots).await?;
        checked_premium(self.environment(), order, lots, item, terms, &response)
    }
}

fn checked_premium(
    environment: Environment,
    order: &PreparedOrder,
    lots: i64,
    item: &VerifiedInstrument,
    terms: &DatedTerms,
    response: &Value,
) -> anyhow::Result<OptionOrderPremium> {
    let rub = Currency::RUB();
    let manifest = &item.manifest;
    anyhow::ensure!(
        (1..=order.lots()).contains(&lots)
            && manifest.family == InstrumentFamily::Option
            && order.matches_listing(item)
            && order.instrument() == terms.instrument
            && order.terms_id() == terms.id
            && item.terms_id == terms.id
            && Decimal::from(order.native_units(1)?) == terms.money.lot_size
            && terms.money.currency == rub
            && matches!(terms.money.quotation, QuoteConvention::CurrencyPerUnit)
            && integer(&response["lotsRequested"])? == lots,
        "option premium terms or lots mismatch"
    );
    let price = order.native_price().context("missing option limit")?;
    let contracts = Decimal::from(order.native_units(lots)?);
    let amount = |money: MoneyTerms| -> anyhow::Result<Decimal> {
        let premium = money.consideration(price, contracts, QuantityUnit::Native)?;
        Ok(Decimal::try_from_i128_with_scale(premium.amount_nanos, 9)?)
    };
    let contract = amount(premium_terms(manifest, terms.money)?)?;
    // Sandbox prices the number of contracts without multiplying by the
    // underlying size. Preserve the two amounts even when they coincide.
    let quoted = match environment {
        Environment::Sandbox => amount(terms.money)?,
        Environment::Production => contract,
    };
    let broker = money(&response["initialOrderAmount"], rub)?;
    let fee = money(&response["executedCommission"], rub)?;
    let total = money(&response["totalOrderAmount"], rub)?;
    let expected = match order.side() {
        OrderSide::Buy => quoted.checked_add(fee),
        OrderSide::Sell => quoted.checked_sub(fee),
    };
    anyhow::ensure!(
        broker == quoted
            && quoted > Decimal::ZERO
            && fee >= Decimal::ZERO
            && expected == Some(total),
        "option premium, commission or cash total mismatch"
    );

    if let Some(reported) = response.get("executedCommissionRub") {
        anyhow::ensure!(
            money(reported, rub)? == fee,
            "conflicting RUB option commission"
        );
    }
    let cash_flow = if order.side() == OrderSide::Buy {
        -total
    } else {
        total
    };
    let exact = |value| Money::from_decimal_exact(value, rub);
    Ok(OptionOrderPremium {
        contract_premium: exact(contract)?,
        broker_premium: exact(broker)?,
        commission: exact(fee)?,
        cash_flow: exact(cash_flow)?,
    })
}

#[cfg(test)]
mod tests {
    use nautilus_core::UUID4;
    use nautilus_model::identifiers::ClientOrderId;
    use serde_json::json;

    use super::*;
    use crate::orders::OrderInstruction;

    #[rstest::rstest]
    #[case(OrderSide::Buy, 10_005_000_000)]
    #[case(OrderSide::Sell, 9_995_000_000)]
    fn option_price_rechecks_only_unfilled_lots(#[case] side: OrderSide, #[case] total: i64) {
        let (mut item, mut terms) = crate::orders::tests::bond_fixture();
        item.manifest.family = InstrumentFamily::Option;
        item.manifest.expected_underlying_units = Some(Decimal::from(100));
        terms.money.quotation = QuoteConvention::CurrencyPerUnit;
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("partial"),
            &item,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(3),
            Some(Decimal::TEN),
            11.into(),
            5,
        )
        .unwrap();
        let rub = |amount: i64| json!({"currency":"rub","units":(amount/1_000_000_000).to_string(),"nano":amount%1_000_000_000});
        let response = json!({
            "lotsRequested":"1","initialOrderAmount":rub(10_000_000_000),
            "executedCommission":rub(5_000_000),"totalOrderAmount":rub(total),
        });
        let check = |lots, value: &Value| {
            checked_premium(Environment::Sandbox, &order, lots, &item, &terms, value)
        };
        let quote = check(1, &response).unwrap();
        assert_eq!(quote.broker_premium.as_decimal(), Decimal::TEN);
        assert_eq!(quote.contract_premium.as_decimal(), Decimal::from(1000));
        assert_eq!(quote.commission.as_decimal(), Decimal::new(5, 3));
        assert!(check(3, &response).is_err());
        for lots in [0_i64, 4] {
            let mut invalid = response.clone();
            invalid["lotsRequested"] = json!(lots.to_string());
            invalid["initialOrderAmount"] = rub(10_000_000_000 * lots);
            invalid["executedCommission"] = rub(5_000_000 * lots);
            invalid["totalOrderAmount"] = rub(total * lots);
            assert!(check(lots, &invalid).is_err());
        }
    }

    #[rstest::rstest]
    #[case(Environment::Sandbox, OrderSide::Buy, 100, 2, 1_000_000, 2, 1_000_000)]
    #[case(
        Environment::Sandbox,
        OrderSide::Sell,
        100,
        2,
        1_000_000,
        1,
        999_000_000
    )]
    #[case(Environment::Production, OrderSide::Buy, 100, 200, 0, 206, 0)]
    #[case(Environment::Production, OrderSide::Sell, 100, 200, 0, 194, 0)]
    #[case(Environment::Production, OrderSide::Sell, 1, 0, 60_000_000, 0, -30_000_000)]
    fn option_premium_checks_multiplier_and_signed_cash_flow(
        #[case] environment: Environment,
        #[case] side: OrderSide,
        #[case] size: i64,
        #[case] units: i64,
        #[case] fee_nanos: i32,
        #[case] total: i64,
        #[case] total_nanos: i32,
    ) {
        let (mut item, mut terms) = crate::orders::tests::bond_fixture();
        item.manifest.family = InstrumentFamily::Option;
        item.manifest.expected_underlying_units = Some(Decimal::from(size));
        terms.money.quotation = QuoteConvention::CurrencyPerUnit;
        let (lots, price) = if size == 1 {
            (3, Decimal::new(1, 2))
        } else {
            (2, Decimal::ONE)
        };
        let order = PreparedOrder::prepare(
            "account",
            UUID4::new(),
            ClientOrderId::from("opt"),
            &item,
            &terms,
            side,
            OrderInstruction::LimitDay,
            Decimal::from(lots),
            Some(price),
            11.into(),
            5,
        )
        .unwrap();
        let rub = |v: i64, nano: i32| json!({"currency":"rub","units":v.to_string(),"nano":nano});
        let fee = rub(if units == 200 { 6 } else { 0 }, fee_nanos);
        let response = json!({
            "lotsRequested":lots.to_string(),
            "initialOrderAmount":rub(units,if units==0 {30_000_000} else {0}),
            "executedCommission":fee,
            "executedCommissionRub":fee,
            "totalOrderAmount":rub(total,total_nanos),
        });
        let check =
            |row: &Value| checked_premium(environment, &order, order.lots(), &item, &terms, row);
        let quote = check(&response).unwrap();
        let base = price * Decimal::from(lots);
        let contract = base * Decimal::from(size);
        assert_eq!(quote.contract_premium.as_decimal(), contract);
        assert_eq!(
            quote.broker_premium.as_decimal(),
            if environment == Environment::Production {
                contract
            } else {
                base
            }
        );
        let flow = Decimal::from(total) + Decimal::new(i64::from(total_nanos), 9);
        assert_eq!(
            quote.cash_flow.as_decimal(),
            if side == OrderSide::Buy { -flow } else { flow }
        );

        for (path, value) in [
            ("/lotsRequested", json!("1")),
            ("/initialOrderAmount/units", json!("1")),
            ("/executedCommissionRub/currency", json!("usd")),
            ("/executedCommission/nano", json!(fee_nanos + 1)),
            ("/totalOrderAmount/nano", json!(total_nanos + 1)),
        ] {
            let mut bad = response.clone();
            *bad.pointer_mut(path).unwrap() = value;
            assert!(check(&bad).is_err(), "{path}");
        }
    }
}

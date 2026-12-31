//! Native definitions shared by the instrument provider and execution clients.

use anyhow::Context;
use nautilus_common::clients::ClientConnectionIssue;
use nautilus_core::{Params, UnixNanos, datetime::try_datetime_to_unix_nanos};
use nautilus_model::{
    accounts::margin_model::{FUTURES_MARGIN_PER_LOT, FUTURES_MARGIN_VALID_THROUGH_NS},
    data::QuoteTick,
    enums::{AssetClass, ExerciseStyle, OptionKind, OptionPremiumStyle, SettlementType},
    financial::{QuantityUnit, QuoteConvention, TermsBook},
    identifiers::Symbol,
    instruments::{
        BondMaturity, Commodity, CurrencyPair, FuturesContract, InstrumentAny, OptionContract,
    },
    types::{Currency, Price, Quantity},
};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    market::FuturesMark,
    moex::MoexContractSnapshot,
    provider::{
        DerivativeTradingWindow, FuturesTermsComparison, FuturesTermsConflict, InstrumentFamily,
        TBankInstrumentUniverse, VerifiedInstrument,
    },
    tbank::{Quotation, TBankClient},
};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Reference {
    nominal: Option<DenominatedQuote>,
    strike_price: Option<DenominatedQuote>,
    basic_asset: Option<String>,
    asset_type: Option<String>,
    direction: Option<String>,
    style: Option<String>,
    placement_date: Option<jiff::Timestamp>,
    maturity_date: Option<jiff::Timestamp>,
    perpetual_flag: Option<bool>,
}

#[derive(Deserialize)]
struct DenominatedQuote {
    currency: String,
    #[serde(flatten)]
    quote: Quotation,
}

fn asset_class(row: &Reference) -> anyhow::Result<AssetClass> {
    Ok(match row.asset_type.as_deref() {
        Some("TYPE_SECURITY") => AssetClass::Equity,
        Some("TYPE_INDEX") => AssetClass::Index,
        Some("TYPE_CURRENCY") => AssetClass::FX,
        Some("TYPE_COMMODITY") => AssetClass::Commodity,
        _ => anyhow::bail!("unsupported broker derivative underlying class"),
    })
}

// Validate the unit conversion before a reference enters the provider or
// execution client, and use the same conversion when building the instrument.
pub(super) fn delivery_multiplier(
    asset: Currency,
    settlement: Currency,
    units: Decimal,
) -> anyhow::Result<Quantity> {
    anyhow::ensure!(
        asset != settlement,
        "deliverable asset cannot be its settlement currency"
    );
    anyhow::ensure!(
        units.is_integer() && units > Decimal::ZERO,
        "invalid quote nominal"
    );

    if is_metal(asset) {
        anyhow::ensure!(units == Decimal::ONE, "non-unit metal quote");
    }
    let multiplier = Quantity::from_decimal(
        Decimal::ONE
            .checked_div(units)
            .context("invalid quote nominal")?
            .normalize(),
    )?;
    anyhow::ensure!(
        multiplier.as_decimal().checked_mul(units) == Some(Decimal::ONE),
        "inexact deliverable multiplier"
    );
    Ok(multiplier)
}

fn is_metal(asset: Currency) -> bool {
    matches!(asset.code.as_str(), "XAG" | "XAU" | "XPT" | "XPD")
}

pub(crate) struct MarketDefinition {
    pub instrument: InstrumentAny,
    /// A deliverable asset is held in an actual wallet at the sandbox broker.
    pub asset_wallet: Option<Currency>,
}

pub(crate) fn definition(
    verified: &VerifiedInstrument,
    book: &TermsBook,
    futures_margin_ratio: Option<Decimal>,
) -> anyhow::Result<MarketDefinition> {
    if matches!(
        verified.manifest.family,
        InstrumentFamily::Share | InstrumentFamily::Fund
    ) {
        let at = verified.observed_at;
        let terms = book.resolve(verified.manifest.mapping.instrument, at, at)?;
        return Ok(MarketDefinition {
            instrument: spot_instrument(verified, terms.money.currency, Some(book))?,
            asset_wallet: None,
        });
    }
    let manifest = &verified.manifest;
    let mapping = &manifest.mapping;
    anyhow::ensure!(
        mapping.size_precision == 0,
        "sandbox instruments require integral native quantities"
    );
    let at = verified.observed_at;
    let terms = book.resolve(mapping.instrument, at, at)?;
    let currency = terms.money.currency;
    anyhow::ensure!(
        manifest.family == InstrumentFamily::Bond || currency == Currency::RUB(),
        "unsupported derivative or deliverable settlement currency"
    );
    let row: Reference = serde_json::from_value(
        verified
            .source
            .get("instrument")
            .context("missing instrument reference")?
            .clone(),
    )?;
    let symbol = Symbol::from(manifest.ticker.as_str());
    let tick = Price::from_decimal_dp(verified.min_price_increment, mapping.price_precision)?;
    let lot = Quantity::from(u64::from(mapping.lot_size));
    let one = Quantity::from(1);
    let date = |value: Option<jiff::Timestamp>| -> anyhow::Result<UnixNanos> {
        try_datetime_to_unix_nanos(value.context("missing lifecycle date")?)
    };
    let mut asset_wallet = None;
    let instrument = match manifest.family {
        InstrumentFamily::Currency => {
            let nominal = row.nominal.context("missing deliverable nominal")?;
            let units = nominal.quote.decimal()?;
            let asset: Currency = nominal.currency.to_ascii_uppercase().parse()?;
            let multiplier = delivery_multiplier(asset, currency, units)?;
            let quote_units = u64::try_from(units)?;
            asset_wallet = Some(asset);
            if is_metal(asset) {
                InstrumentAny::Commodity(
                    Commodity::builder()
                        .instrument_id(mapping.instrument)
                        .raw_symbol(symbol)
                        .asset_class(AssetClass::Commodity)
                        .info(Params::new(
                            [(
                                Commodity::DELIVERY_CURRENCY.to_owned(),
                                json!(asset.code.as_str()),
                            )]
                            .into_iter()
                            .collect(),
                        ))
                        .quote_currency(currency)
                        .price_precision(mapping.price_precision)
                        .size_precision(0)
                        .price_increment(tick)
                        .size_increment(one)
                        .lot_size(lot)
                        .ts_event(at)
                        .ts_init(at)
                        .build()?,
                )
            } else {
                InstrumentAny::CurrencyPair(
                    CurrencyPair::builder()
                        .instrument_id(mapping.instrument)
                        .raw_symbol(symbol)
                        .base_currency(asset)
                        .maybe_info((quote_units != 1).then(|| {
                            Params::new(
                                [(CurrencyPair::QUOTE_NOMINAL.to_owned(), json!(quote_units))]
                                    .into_iter()
                                    .collect(),
                            )
                        }))
                        .multiplier(multiplier)
                        .quote_currency(currency)
                        .price_precision(mapping.price_precision)
                        .size_precision(0)
                        .price_increment(tick)
                        .size_increment(one)
                        .lot_size(lot)
                        .ts_event(at)
                        .ts_init(at)
                        .build()?,
                )
            }
        }
        InstrumentFamily::Bond => {
            let maturity = match (row.perpetual_flag, row.maturity_date) {
                (Some(true), None) => BondMaturity::Perpetual,
                (Some(true), Some(_)) => anyhow::bail!("perpetual bond has a maturity date"),
                (_, end) => BondMaturity::Dated(date(end)?),
            };
            InstrumentAny::Bond(verified.bond_with_maturity(
                book,
                date(row.placement_date)?,
                maturity,
            )?)
        }
        InstrumentFamily::Future => {
            let QuoteConvention::Points { tick_value } = terms.money.quotation else {
                anyhow::bail!("future requires point-based terms");
            };
            let multiplier = tick_value
                .checked_div(terms.money.price_increment)
                .context("invalid futures price multiplier")?;
            let native_multiplier = Quantity::from_decimal(multiplier.normalize())?;
            anyhow::ensure!(
                native_multiplier
                    .as_decimal()
                    .checked_mul(terms.money.price_increment)
                    == Some(tick_value),
                "inexact futures price multiplier"
            );
            // Matching must stop at the trading cutoff even when the broker
            // dates expiration to the following day. Keep both in the provider.
            let expiry = manifest.expected_expiry.context("missing futures expiry")?;
            let listing = &verified.source["instrument"];
            let end = if listing.get("lastTradeDate").is_some() {
                DerivativeTradingWindow::from_listing(listing)?
                    .last_trade
                    .min(expiry)
            } else {
                expiry
            };
            InstrumentAny::FuturesContract(
                FuturesContract::builder()
                    .instrument_id(mapping.instrument)
                    .raw_symbol(symbol)
                    .asset_class(asset_class(&row)?)
                    .underlying(
                        row.basic_asset
                            .context("missing futures underlying")?
                            .as_str()
                            .into(),
                    )
                    .activation_ns(
                        manifest
                            .expected_activation
                            .context("missing futures activation")?,
                    )
                    .expiration_ns(end)
                    .currency(currency)
                    .price_precision(mapping.price_precision)
                    .price_increment(tick)
                    .multiplier(native_multiplier)
                    .lot_size(lot)
                    .margin_init(futures_margin_ratio.context("missing current futures margin")?)
                    .ts_event(at)
                    .ts_init(at)
                    .build()?,
            )
        }
        InstrumentFamily::Option => {
            let option_kind = match row.direction.as_deref() {
                Some("OPTION_DIRECTION_CALL") => OptionKind::Call,
                Some("OPTION_DIRECTION_PUT") => OptionKind::Put,
                _ => anyhow::bail!("missing option direction"),
            };
            let exercise_style = match row.style.as_deref() {
                Some("OPTION_STYLE_EUROPEAN") => ExerciseStyle::European,
                Some("OPTION_STYLE_AMERICAN") => ExerciseStyle::American,
                _ => anyhow::bail!("missing option exercise style"),
            };
            let class = asset_class(&row)?;
            let strike = row.strike_price.context("missing option strike")?;
            let strike_price = Price::from_decimal(strike.quote.decimal()?.normalize())?;
            anyhow::ensure!(
                strike_price.as_decimal() == strike.quote.decimal()?,
                "inexact option strike"
            );
            let multiplier = manifest
                .expected_underlying_units
                .context("missing option multiplier")?;
            let native_multiplier = Quantity::from_decimal(multiplier.normalize())?;
            anyhow::ensure!(
                native_multiplier.as_decimal() == multiplier,
                "inexact option multiplier"
            );
            let listing = &verified.source["instrument"];
            let info = if listing.get("lastTradeDate").is_some() {
                let last = DerivativeTradingWindow::from_listing(listing)?.last_trade;
                Some(Params::new(
                    [(
                        OptionContract::MOEX_LAST_TRADE_NS.to_owned(),
                        json!(last.as_u64()),
                    )]
                    .into_iter()
                    .collect(),
                ))
            } else {
                None
            };
            InstrumentAny::OptionContract(
                OptionContract::builder()
                    .maybe_info(info)
                    .instrument_id(mapping.instrument)
                    .raw_symbol(symbol)
                    .asset_class(class)
                    .underlying(
                        row.basic_asset
                            .context("missing option underlying")?
                            .as_str()
                            .into(),
                    )
                    .option_kind(option_kind)
                    .strike_price(strike_price)
                    .strike_currency(strike.currency.to_ascii_uppercase().parse()?)
                    .quote_currency(currency)
                    .settlement_currency(currency)
                    .premium_style(OptionPremiumStyle::Upfront)
                    .exercise_style(exercise_style)
                    .settlement_type(SettlementType::Cash)
                    .activation_ns(
                        manifest
                            .expected_activation
                            .context("missing option activation")?,
                    )
                    .expiration_ns(manifest.expected_expiry.context("missing option expiry")?)
                    .price_precision(mapping.price_precision)
                    .price_increment(tick)
                    .multiplier(native_multiplier)
                    .lot_size(lot)
                    .ts_event(at)
                    .ts_init(at)
                    .build()?,
            )
        }
        _ => anyhow::bail!("unsupported instrument for the scoped sandbox execution client"),
    };
    Ok(MarketDefinition {
        instrument,
        asset_wallet,
    })
}

// Keep the evidence input typed in this module rather than from arbitrary configuration fields.
pub(crate) fn money(value: &Value, currency: Currency) -> anyhow::Result<Decimal> {
    let row: DenominatedQuote = serde_json::from_value(value.clone())?;
    anyhow::ensure!(
        row.currency.eq_ignore_ascii_case(currency.code.as_str()),
        "broker money currency mismatch"
    );
    row.quote.decimal()
}

pub(crate) fn spot_instrument(
    verified: &VerifiedInstrument,
    currency: Currency,
    book: Option<&TermsBook>,
) -> anyhow::Result<InstrumentAny> {
    use nautilus_model::{
        identifiers::Symbol,
        instruments::{Equity, InstrumentAny},
        types::{Price, Quantity},
    };

    let manifest = &verified.manifest;
    if manifest.family == InstrumentFamily::Bond {
        let book = book.context("missing native bond terms")?;
        let terms = book.resolve(
            manifest.mapping.instrument,
            verified.observed_at,
            verified.observed_at,
        )?;
        anyhow::ensure!(
            terms.money.currency == currency
                && matches!(terms.money.quotation, QuoteConvention::CleanPercent { nominal_currency, .. } if nominal_currency == currency),
            "bond execution currency mismatch"
        );
        let instrument = definition(verified, book, None)?.instrument;
        anyhow::ensure!(
            matches!(&instrument, InstrumentAny::Bond(bond) if bond.maturity_at().is_some()),
            "perpetual bond execution unsupported"
        );
        return Ok(instrument);
    }
    let mapping = &manifest.mapping;
    let equity = Equity::builder()
        .instrument_id(mapping.instrument)
        .raw_symbol(Symbol::new_checked(manifest.ticker.as_str())?)
        .maybe_isin(manifest.isin.as_deref().map(Into::into))
        .currency(currency)
        .price_precision(mapping.price_precision)
        .price_increment(Price::from_decimal_dp(
            verified.min_price_increment,
            mapping.price_precision,
        )?)
        .lot_size(Quantity::from(u64::from(mapping.lot_size)))
        .ts_event(verified.observed_at)
        .ts_init(verified.observed_at)
        .build()?;
    Ok(InstrumentAny::Equity(equity))
}

pub(crate) async fn futures_margin(
    client: &TBankClient,
    verified: &VerifiedInstrument,
) -> anyhow::Result<(Decimal, Decimal)> {
    let raw = client
        .post(
            "InstrumentsService",
            "GetFuturesMargin",
            json!({
                "instrumentId": verified.manifest.mapping.uid,
            }),
        )
        .await?;
    verified_futures_margin(&raw, verified)
}

fn verified_futures_margin(
    raw: &Value,
    verified: &VerifiedInstrument,
) -> anyhow::Result<(Decimal, Decimal)> {
    // The margin response can cross a contract specification update.
    // Its ticks must agree with the reference used to price this order.
    let tick = |value: &Value| serde_json::from_value::<Quotation>(value.clone())?.decimal();
    let value = tick(&raw["minPriceIncrementAmount"])?;
    anyhow::ensure!(
        verified.manifest.family == InstrumentFamily::Future
            && tick(&raw["minPriceIncrement"])? == verified.min_price_increment
            && value > Decimal::ZERO
            && value == tick(&verified.source["instrument"]["minPriceIncrementAmount"])?,
        "futures margin and verified contract ticks disagree"
    );
    margin_amounts(raw)
}

fn margin_amounts(raw: &Value) -> anyhow::Result<(Decimal, Decimal)> {
    let row = |key| money(&raw[key], Currency::RUB());
    let buy = row("initialMarginOnBuy")?;
    let sell = row("initialMarginOnSell")?;
    anyhow::ensure!(
        buy > Decimal::ZERO && sell > Decimal::ZERO,
        "futures margin not supplied by broker"
    );
    Ok((buy, sell))
}

fn rfud_margin_at(
    snapshot: &MoexContractSnapshot,
    zone: jiff::tz::TimeZone,
    as_of: UnixNanos,
) -> anyhow::Result<UnixNanos> {
    let margin_time = snapshot
        .im_time
        .as_deref()
        .context("missing RFUD margin time")?
        .parse::<jiff::civil::DateTime>()?
        .to_zoned(zone)?
        .timestamp();
    let margin_at = try_datetime_to_unix_nanos(margin_time)?;
    anyhow::ensure!(
        !margin_at.is_zero()
            && margin_at <= snapshot.ts_init
            && snapshot.ts_event == snapshot.ts_init
            && snapshot.ts_init <= as_of
            && snapshot.source_sha256.len() == 64
            && snapshot
                .source_sha256
                .bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase()),
        "invalid RFUD evidence or observation clocks"
    );
    Ok(margin_at)
}

impl FuturesTermsComparison {
    fn check(mut self) -> Self {
        if self.broker_price_increment != self.exchange_price_increment {
            self.conflicts.push(FuturesTermsConflict::PriceIncrement);
        }

        if self.broker_tick_rub != self.exchange_tick_rub {
            self.conflicts.push(FuturesTermsConflict::TickValue);
        }

        if self.exchange_initial_margin_rub
            != Some(self.broker_buy_margin_rub.max(self.broker_sell_margin_rub))
        {
            self.conflicts.push(FuturesTermsConflict::InitialMargin);
        }

        if self.as_of_ns - self.broker_received_ns > self.max_reference_age_ns {
            self.conflicts
                .push(FuturesTermsConflict::StaleBrokerReference);
        }

        if self.as_of_ns - self.exchange_received_ns > self.max_reference_age_ns {
            self.conflicts
                .push(FuturesTermsConflict::StaleExchangeReference);
        }

        if self.as_of_ns - self.margin_published_ns > self.max_margin_age_ns {
            self.conflicts.push(FuturesTermsConflict::StaleMargin);
        }
        self
    }
}

struct FuturesEvidence {
    verified: VerifiedInstrument,
    book: TermsBook,
    comparison: FuturesTermsComparison,
}

impl TBankInstrumentUniverse {
    /// Check the selected RFUD listing before requesting a quote. Return buy
    /// and sell margin per contract in RUB and the inclusive reference deadline.
    ///
    /// # Errors
    /// Returns an error if either source is missing, stale or inconsistent.
    pub fn confirmed_futures_margin(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of: UnixNanos,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> anyhow::Result<(Decimal, Decimal, UnixNanos)> {
        let terms =
            self.confirm_margin(snapshot, as_of, max_reference_age_ns, max_margin_age_ns)?;
        let report = terms.comparison;
        Ok((
            report.broker_buy_margin_rub,
            report.broker_sell_margin_rub,
            report.deadline_ns.into(),
        ))
    }

    /// Compare the retained listing and RFUD observation before requesting a quote.
    /// Report all pricing, margin and freshness conflicts together.
    ///
    /// # Errors
    /// Returns an error if the issue, observation clocks or required evidence are invalid.
    pub fn compare_futures_terms(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of: UnixNanos,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> anyhow::Result<FuturesTermsComparison> {
        Ok(self
            .futures_evidence(snapshot, as_of, max_reference_age_ns, max_margin_age_ns)?
            .comparison)
    }

    fn confirm_margin(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of: UnixNanos,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> anyhow::Result<FuturesEvidence> {
        let evidence =
            self.futures_evidence(snapshot, as_of, max_reference_age_ns, max_margin_age_ns)?;

        if let Some(reason) = evidence.comparison.conflicts.first() {
            match reason {
                FuturesTermsConflict::PriceIncrement | FuturesTermsConflict::TickValue => {
                    anyhow::bail!("RFUD futures grid mismatch")
                }
                FuturesTermsConflict::InitialMargin => anyhow::bail!("RFUD margin mismatch"),
                FuturesTermsConflict::StaleBrokerReference
                | FuturesTermsConflict::StaleExchangeReference
                | FuturesTermsConflict::StaleMargin => {
                    anyhow::bail!("stale RFUD margin or reference")
                }
            }
        }
        Ok(evidence)
    }

    fn futures_evidence(
        &self,
        snapshot: &MoexContractSnapshot,
        as_of: UnixNanos,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> anyhow::Result<FuturesEvidence> {
        let id = snapshot.instrument_id;
        let source = self
            .derivative_source(id)?
            .context("missing retained futures listing")?;
        let (verified, book) = self.archived_contract(source)?;
        let listing = &verified.source["instrument"];
        let window = DerivativeTradingWindow::from_listing(listing)?;
        let zone = jiff::tz::TimeZone::get("Europe/Moscow")?;
        let last = jiff::Timestamp::from_nanosecond(i128::from(window.last_trade.as_u64()))?
            .to_zoned(zone.clone())
            .date();
        anyhow::ensure!(
            verified.manifest.family == InstrumentFamily::Future
                && verified.manifest.mapping.instrument == id
                && verified.manifest.mapping.lot_size == 1
                && snapshot.board == "RFUD"
                && id.to_string().ends_with("-SPBFUT.MOEX")
                && snapshot.last_trade_date == last.to_string()
                && window.contains(as_of),
            "RFUD listing or trading window mismatch"
        );
        let amounts = margin_amounts(listing)?;
        let value =
            serde_json::from_value::<Quotation>(listing["minPriceIncrementAmount"].clone())?
                .decimal()?;
        let delivery = snapshot.last_delivery_date.parse::<jiff::civil::Date>()?;
        anyhow::ensure!(
            delivery >= last
                && delivery.to_string() == snapshot.last_delivery_date
                && snapshot.min_step > Decimal::ZERO
                && snapshot.step_price > Decimal::ZERO
                && snapshot
                    .initial_margin
                    .is_none_or(|amount| amount >= Decimal::ZERO),
            "invalid RFUD dates, grid or margin"
        );
        let margin_at = rfud_margin_at(snapshot, zone, as_of)?;
        anyhow::ensure!(
            verified.observed_at <= as_of && max_reference_age_ns > 0 && max_margin_age_ns > 0,
            "invalid RFUD evidence or observation clocks"
        );
        let oldest = verified.observed_at.min(snapshot.ts_init);
        let deadline = oldest
            .as_u64()
            .checked_add(max_reference_age_ns)
            .context("futures reference age overflow")?
            .min(
                margin_at
                    .as_u64()
                    .checked_add(max_margin_age_ns)
                    .context("RFUD margin age overflow")?,
            )
            .min(window.last_trade.min(window.expiry).as_u64() - 1);
        let publication = book
            .publications(id)
            .next()
            .context("missing futures publication")?;
        let comparison = FuturesTermsComparison {
            instrument_id: id,
            as_of_ns: as_of.as_u64(),
            broker_received_ns: verified.observed_at.as_u64(),
            exchange_received_ns: snapshot.ts_init.as_u64(),
            margin_published_ns: margin_at.as_u64(),
            deadline_ns: deadline,
            max_reference_age_ns,
            max_margin_age_ns,
            broker_source_sha256: publication.source_sha256.clone(),
            exchange_source_sha256: snapshot.source_sha256.clone(),
            last_trade_date: snapshot.last_trade_date.clone(),
            exchange_last_delivery_date: snapshot.last_delivery_date.clone(),
            broker_expiry_ns: window.expiry.as_u64(),
            broker_price_increment: verified.min_price_increment,
            exchange_price_increment: snapshot.min_step,
            broker_tick_rub: value,
            exchange_tick_rub: snapshot.step_price,
            broker_buy_margin_rub: amounts.0,
            broker_sell_margin_rub: amounts.1,
            exchange_initial_margin_rub: snapshot.initial_margin,
            conflicts: Vec::new(),
        }
        .check();
        Ok(FuturesEvidence {
            verified,
            book,
            comparison,
        })
    }

    /// Build a futures definition from the retained broker listing, an RFUD
    /// observation and a bid available at the requested valuation time.
    ///
    /// Require exact grids and equality between INITIALMARGIN and the higher
    /// broker side. Keep the two original side amounts for portfolio accounting.
    /// The reference age applies to the listing, ISS receipt and bid event.
    /// The separate margin age starts at the Moscow IMTIME publication.
    ///
    /// # Errors
    /// Returns an error if either source is missing, stale or inconsistent.
    pub fn load_confirmed_future(
        &self,
        snapshot: &MoexContractSnapshot,
        quote: &QuoteTick,
        as_of: UnixNanos,
        max_reference_age_ns: u64,
        max_margin_age_ns: u64,
    ) -> anyhow::Result<InstrumentAny> {
        let FuturesEvidence {
            verified,
            book,
            comparison,
        } = self.confirm_margin(snapshot, as_of, max_reference_age_ns, max_margin_age_ns)?;
        let amounts = (
            comparison.broker_buy_margin_rub,
            comparison.broker_sell_margin_rub,
        );
        let deadline = comparison.deadline_ns;
        anyhow::ensure!(
            quote.instrument_id == snapshot.instrument_id
                && verified
                    .manifest
                    .expected_activation
                    .is_some_and(|first| first <= quote.ts_event)
                && quote.ts_event <= quote.ts_init
                && quote.ts_init <= as_of,
            "invalid RFUD quote identity or observation clocks"
        );
        let deadline = deadline.min(
            quote
                .ts_event
                .as_u64()
                .checked_add(max_reference_age_ns)
                .context("quote age overflow")?,
        );
        anyhow::ensure!(as_of.as_u64() <= deadline, "stale RFUD quote");
        let ratio = margin_ratio(&verified, &book, amounts, quote.bid_price, as_of)?;
        let mut result = definition(&verified, &book, Some(ratio))?;
        attach_futures_margin(
            &mut result,
            amounts,
            as_of,
            [
                (FUTURES_MARGIN_VALID_THROUGH_NS.to_owned(), json!(deadline)),
                (
                    "moex_rfud_source_sha256".to_owned(),
                    json!(snapshot.source_sha256),
                ),
                (
                    "moex_rfud_received_ns".to_owned(),
                    json!(snapshot.ts_init.as_u64()),
                ),
                (
                    "moex_rfud_im_time_ns".to_owned(),
                    json!(comparison.margin_published_ns),
                ),
                ("margin_price_source".to_owned(), json!("bid")),
                (
                    "margin_price".to_owned(),
                    json!(quote.bid_price.to_string()),
                ),
                (
                    "margin_price_ts_event".to_owned(),
                    json!(quote.ts_event.as_u64()),
                ),
            ],
        )?;
        Ok(result.instrument)
    }
}

pub(crate) fn archived_future(
    verified: &VerifiedInstrument,
    book: &TermsBook,
    quote: &QuoteTick,
) -> anyhow::Result<InstrumentAny> {
    anyhow::ensure!(
        verified.manifest.family == InstrumentFamily::Future
            && quote.instrument_id == verified.manifest.mapping.instrument
            && quote.ts_event <= quote.ts_init
            && quote.ts_init <= verified.observed_at,
        "expected a matching futures quote available at observation"
    );
    let amounts = margin_amounts(&verified.source["instrument"])?;
    let ratio = margin_ratio(
        verified,
        book,
        amounts,
        quote.bid_price,
        verified.observed_at,
    )?;
    let mut result = definition(verified, book, Some(ratio))?;
    attach_futures_margin(&mut result, amounts, verified.observed_at, [])?;
    Ok(result.instrument)
}

fn attach_futures_margin(
    definition: &mut MarketDefinition,
    (buy, sell): (Decimal, Decimal),
    available_at: UnixNanos,
    reference: impl IntoIterator<Item = (String, Value)>,
) -> anyhow::Result<()> {
    let InstrumentAny::FuturesContract(future) = &mut definition.instrument else {
        anyhow::bail!("expected a futures contract for fixed margin");
    };
    anyhow::ensure!(
        future.ts_init <= available_at && available_at < future.expiration_ns,
        "futures margin outside contract observation window"
    );
    future.ts_init = available_at;
    let spec = json!({
        "instrument": future.id.to_string(),
        "currency": future.currency.code.as_str(),
        "lot_size": future.lot_size.to_string(),
        "buy": buy.normalize().to_string(),
        "sell": sell.normalize().to_string(),
    });
    future.info = Some(Params::new(
        reference
            .into_iter()
            .chain([(FUTURES_MARGIN_PER_LOT.to_owned(), spec)])
            .collect(),
    ));
    Ok(())
}

fn margin_ratio(
    verified: &VerifiedInstrument,
    book: &TermsBook,
    (buy, sell): (Decimal, Decimal),
    price: Price,
    at: UnixNanos,
) -> anyhow::Result<Decimal> {
    let mapping = &verified.manifest.mapping;
    let terms = book.resolve(mapping.instrument, at, at)?;
    anyhow::ensure!(
        terms.id == verified.terms_id
            && price.as_decimal().checked_rem(terms.money.price_increment) == Some(Decimal::ZERO),
        "futures terms or quote grid mismatch"
    );
    let notional = terms.money.consideration(
        price.as_decimal().abs(),
        Decimal::from(mapping.lot_size),
        QuantityUnit::Native,
    )?;
    let notional = Decimal::try_from_i128_with_scale(notional.amount_nanos, 9)?;
    Ok(buy
        .max(sell)
        .checked_div(notional)
        .context("invalid futures margin ratio")?
        .round_dp_with_strategy(9, RoundingStrategy::ToPositiveInfinity))
}

#[derive(Clone, Copy)]
pub(crate) enum DefinitionPurpose {
    Reconciliation { max_age_ns: u64 },
    Data,
    Execution { max_age_ns: u64 },
}

impl DefinitionPurpose {
    fn reference(
        self,
        mark: FuturesMark,
        now: UnixNanos,
    ) -> anyhow::Result<(&'static str, Price, UnixNanos)> {
        match (self, mark) {
            (_, FuturesMark::Close(_, at) | FuturesMark::Bid(_, at)) if at > now => {
                anyhow::bail!(ClientConnectionIssue::FutureDatedReference)
            }
            (Self::Data | Self::Reconciliation { .. }, FuturesMark::Close(price, at)) => {
                Ok(("close", price, at))
            }
            (Self::Data, FuturesMark::Bid(price, at)) => Ok(("bid", price, at)),
            (
                Self::Execution { max_age_ns } | Self::Reconciliation { max_age_ns },
                FuturesMark::Bid(price, at),
            ) => {
                let age_ns = now.as_u64() - at.as_u64();
                anyhow::ensure!(
                    age_ns <= max_age_ns,
                    ClientConnectionIssue::StaleMarginQuote { age_ns, max_age_ns }
                );
                Ok(("bid", price, at))
            }
            (Self::Execution { .. }, FuturesMark::Close(..)) => {
                anyhow::bail!(ClientConnectionIssue::MissingMarginQuote)
            }
        }
    }
}

pub(crate) async fn current_definition(
    client: &TBankClient,
    verified: &VerifiedInstrument,
    book: &TermsBook,
    purpose: DefinitionPurpose,
) -> anyhow::Result<MarketDefinition> {
    if verified.manifest.family == InstrumentFamily::Bond
        && !matches!(purpose, DefinitionPurpose::Data)
    {
        return Ok(MarketDefinition {
            instrument: spot_instrument(verified, Currency::RUB(), Some(book))?,
            asset_wallet: None,
        });
    }

    if verified.manifest.family != InstrumentFamily::Future {
        return definition(verified, book, None);
    }
    let amounts = futures_margin(client, verified).await?;
    let mark = client.futures_mark(&verified.manifest.mapping).await?;
    let now = nautilus_core::time::get_atomic_clock_realtime().get_time_ns();
    let (source, price, at) = purpose.reference(mark, now)?;
    anyhow::ensure!(
        verified
            .manifest
            .expected_activation
            .is_some_and(|start| start <= at)
            && verified
                .manifest
                .expected_expiry
                .is_some_and(|end| now < end),
        "futures reference outside contract lifecycle"
    );
    let ratio = margin_ratio(verified, book, amounts, price, now)?;
    let mut result = definition(verified, book, Some(ratio))?;
    attach_futures_margin(
        &mut result,
        amounts,
        now,
        [
            ("margin_price_source".to_owned(), json!(source)),
            ("margin_price".to_owned(), json!(price.to_string())),
            ("margin_price_ts_event".to_owned(), json!(at.as_u64())),
        ],
    )?;
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[rstest::rstest]
    fn futures_margin_is_only_available_after_the_reference_and_before_expiry() {
        let mut contract = nautilus_model::instruments::stubs::futures_contract_es(
            Some(1_u64.into()),
            Some(20_u64.into()),
        );
        contract.ts_event = 10_u64.into();
        contract.ts_init = 10_u64.into();
        let mut result = MarketDefinition {
            instrument: InstrumentAny::FuturesContract(contract),
            asset_wallet: None,
        };
        let amounts = (Decimal::ONE, Decimal::TEN);
        assert!(attach_futures_margin(&mut result, amounts, 9_u64.into(), []).is_err());
        assert!(attach_futures_margin(&mut result, amounts, 20_u64.into(), []).is_err());
        attach_futures_margin(&mut result, amounts, 15_u64.into(), []).unwrap();
        let InstrumentAny::FuturesContract(contract) = result.instrument else {
            panic!("expected futures contract");
        };
        assert_eq!(contract.ts_event, UnixNanos::from(10));
        assert_eq!(contract.ts_init, UnixNanos::from(15));
    }

    #[rstest::rstest]
    fn futures_margin_requires_same_price_and_monetary_ticks() {
        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest.family = InstrumentFamily::Future;
        verified.min_price_increment = Decimal::new(1, 2);
        verified.source = json!({"instrument": {
            "minPriceIncrementAmount": {"units":"0","nano":250_000_000}
        }});
        let raw = json!({
            "minPriceIncrement": {"units":"0","nano":10_000_000},
            "minPriceIncrementAmount": {"units":"0","nano":250_000_000},
            "initialMarginOnBuy": {"currency":"rub","units":"150","nano":0},
            "initialMarginOnSell": {"currency":"rub","units":"175","nano":0}
        });
        assert_eq!(
            verified_futures_margin(&raw, &verified).unwrap(),
            (Decimal::from(150), Decimal::from(175))
        );

        for field in ["minPriceIncrement", "minPriceIncrementAmount"] {
            let mut changed = raw.clone();
            changed[field]["nano"] = json!(changed[field]["nano"].as_i64().unwrap() + 1);
            assert!(verified_futures_margin(&changed, &verified).is_err());
            changed[field] = Value::Null;
            assert!(verified_futures_margin(&changed, &verified).is_err());
        }
    }

    #[rstest::rstest]
    fn stopped_reconciliation_accepts_a_close_but_rejects_stale_bids_and_future_marks() {
        let purpose = DefinitionPurpose::Reconciliation { max_age_ns: 10 };
        let now = UnixNanos::from(100_u64);
        let price = Price::from("12.34");
        let prior = UnixNanos::from(89_u64);
        let later = UnixNanos::from(101_u64);
        assert_eq!(
            purpose
                .reference(FuturesMark::Close(price, prior), now)
                .unwrap(),
            ("close", price, prior),
        );
        assert!(
            purpose
                .reference(FuturesMark::Bid(price, prior), now)
                .is_err()
        );
        assert!(
            purpose
                .reference(FuturesMark::Close(price, later), now)
                .is_err()
        );
        assert!(
            purpose
                .reference(FuturesMark::Bid(price, later), now)
                .is_err()
        );
        assert!(purpose.reference(FuturesMark::Bid(price, now), now).is_ok());
    }

    #[rstest::rstest]
    fn execution_requires_a_fresh_bid_even_when_data_has_a_close() {
        let now = UnixNanos::from(100_u64);
        let price = Price::from("12.34");
        let execution = || DefinitionPurpose::Execution { max_age_ns: 10 };
        let later = UnixNanos::from(101);

        for (mark, issue) in [
            (
                FuturesMark::Bid(price, later),
                ClientConnectionIssue::FutureDatedReference,
            ),
            (
                FuturesMark::Close(price, now),
                ClientConnectionIssue::MissingMarginQuote,
            ),
            (
                FuturesMark::Bid(price, 89_u64.into()),
                ClientConnectionIssue::StaleMarginQuote {
                    age_ns: 11,
                    max_age_ns: 10,
                },
            ),
        ] {
            let error = execution().reference(mark, now).unwrap_err();
            assert_eq!(error.downcast_ref::<ClientConnectionIssue>(), Some(&issue));
        }
        assert!(
            DefinitionPurpose::Data
                .reference(FuturesMark::Bid(price, later), now)
                .is_err()
        );
        assert!(
            DefinitionPurpose::Data
                .reference(FuturesMark::Close(price, later), now)
                .is_err()
        );
        assert!(
            execution()
                .reference(FuturesMark::Bid(price, later), now)
                .is_err()
        );
        assert!(
            DefinitionPurpose::Data
                .reference(FuturesMark::Close(price, now), now)
                .is_ok()
        );
        assert!(
            execution()
                .reference(FuturesMark::Close(price, now), now)
                .is_err()
        );
        assert!(
            execution()
                .reference(FuturesMark::Bid(price, 89_u64.into()), now)
                .is_err()
        );
        assert!(
            execution()
                .reference(FuturesMark::Bid(price, 90_u64.into()), now)
                .is_ok()
        );
    }
}

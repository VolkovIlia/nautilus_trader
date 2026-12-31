//! Native observations of daily exchange publications, without inferred clearing times.

use anyhow::Context;
use jiff::{Timestamp, civil::Date, tz::TimeZone};
use nautilus_core::UnixNanos;
use nautilus_model::{
    custom_data,
    data::InstrumentClose,
    enums::InstrumentCloseType,
    financial::{ExactMoney, PositionTreatment, QuoteConvention, TermsBook, variation_margin},
    identifiers::InstrumentId,
    instruments::FuturesContract,
    types::{Currency, Price},
};
#[cfg(feature = "arrow")]
use nautilus_serialization::arrow_custom_data;
use ruint::aliases::U512;
use rust_decimal::Decimal;

use super::{
    IssFuturesHistory, IssOptionHistory, MoexContractSnapshot, MoexFuturesDescription,
    MoexIndicativeRate, MoexOptionDescription, daily, indicative,
};

/// An RFUD daily observation. Swap amounts are monetary values, not fractional rates.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexFuturesSettlement {
    pub instrument_id: InstrumentId,
    pub trade_date: String,
    #[custom_data_field(serde)]
    pub settle_price: Option<Decimal>,
    #[custom_data_field(serde)]
    pub swap_rate_rub: Option<Decimal>,
    #[custom_data_field(serde)]
    pub swap_rate_curr: Option<Decimal>,
    #[custom_data_field(serde)]
    pub open_position: Option<u64>,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

/// An ROPD daily observation in the original quotation units.
#[cfg_attr(
    feature = "arrow",
    arrow_custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")
)]
#[custom_data(pyo3, stub_module = "nautilus_trader.adapters.russian")]
pub struct MoexOptionSettlement {
    pub instrument_id: InstrumentId,
    pub trade_date: String,
    #[custom_data_field(serde)]
    pub settle_price: Option<Decimal>,
    #[custom_data_field(serde)]
    pub theoretical_price: Option<Decimal>,
    #[custom_data_field(serde)]
    pub traded_close: Option<Decimal>,
    #[custom_data_field(serde)]
    pub open_position: Option<u64>,
    pub volume: u64,
    pub num_trades: u64,
    pub source_sha256: String,
    pub ts_event: UnixNanos,
    pub ts_init: UnixNanos,
}

/// Register the derivative observations for native custom data decoding.
pub fn register_moex_settlements() {
    #[cfg(feature = "arrow")]
    {
        nautilus_serialization::ensure_custom_data_registered::<MoexContractSnapshot>();
        nautilus_serialization::ensure_custom_data_registered::<MoexFuturesDescription>();
        nautilus_serialization::ensure_custom_data_registered::<MoexOptionDescription>();
        nautilus_serialization::ensure_custom_data_registered::<MoexIndicativeRate>();
        nautilus_serialization::ensure_custom_data_registered::<MoexFuturesSettlement>();
        nautilus_serialization::ensure_custom_data_registered::<MoexOptionSettlement>();
    }
    #[cfg(not(feature = "arrow"))]
    {
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexContractSnapshot>();
        let _ =
            nautilus_model::data::ensure_custom_data_json_registered::<MoexFuturesDescription>();
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexOptionDescription>();
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexIndicativeRate>();
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexFuturesSettlement>();
        let _ = nautilus_model::data::ensure_custom_data_json_registered::<MoexOptionSettlement>();
    }
}

fn validate(
    secid: &str,
    dates: impl Iterator<Item = Date>,
    received: UnixNanos,
    digest: &str,
) -> anyhow::Result<()> {
    daily::validate_digest(digest)?;
    let mut first = None;
    let mut previous = None;

    for date in dates {
        anyhow::ensure!(
            previous.is_none_or(|day| day < date),
            "unordered ISS observations"
        );
        daily::validate(secid, *first.get_or_insert(date), date, received)?;
        previous = Some(date);
    }
    Ok(())
}

// MOEX indicative variation margin algorithm, section 2(c), formula 2.
// Decimal mantissas have at most 96 bits, scales at most 28. The first
// numerator needs <= 303 bits, the second <= 400, including rounding.
fn indicative_kopecks(
    points: Decimal,
    step: Decimal,
    tick: Decimal,
    rate: Decimal,
) -> anyhow::Result<i128> {
    fn nearest(n: U512, d: U512) -> U512 {
        (n + d / U512::from(2_u8)) / d
    }
    let magnitude = |x: Decimal| U512::from(x.mantissa().unsigned_abs());
    let scale = |x: Decimal| U512::from(10_u128.pow(x.scale()));
    anyhow::ensure!(
        step > Decimal::ZERO && tick > Decimal::ZERO && rate > Decimal::ZERO,
        "invalid indicative price factors"
    );
    let unit = nearest(
        magnitude(tick) * magnitude(rate) * scale(step) * U512::from(100_000_u32),
        scale(tick) * scale(rate) * magnitude(step),
    );
    let cash = nearest(
        magnitude(points) * unit,
        scale(points) * U512::from(1_000_u16),
    );

    if points.is_sign_negative() && cash == U512::from(i128::MIN.unsigned_abs()) {
        return Ok(i128::MIN);
    }
    let amount = i128::try_from(cash).map_err(|_| anyhow::anyhow!("indicative price overflow"))?;
    Ok(if points.is_sign_negative() {
        -amount
    } else {
        amount
    })
}

macro_rules! daily_variation {
    ($row:ty, $suffix:literal, $treatment:ident) => {
        impl $row {
            /// Select one latest visible receipt per trading date and instrument.
            ///
            /// Results follow trading date and instrument order. A newer observation
            /// with a missing settlement price replaces the older price.
            ///
            /// # Errors
            /// Returns an error if identities, dates or receipts are invalid or revisions are ambiguous.
            pub fn latest_visible(rows: &[Self], as_of: UnixNanos) -> anyhow::Result<Vec<Self>> {
                daily::latest_visible(rows, as_of, |row| {
                    let day = row.trade_date.parse::<Date>()?;
                    let id = row.instrument_id.to_string();
                    let secid = id
                        .strip_suffix($suffix)
                        .context("invalid ISS derivative identifier")?;
                    anyhow::ensure!(
                        day.to_string() == row.trade_date && row.ts_event == row.ts_init,
                        "invalid ISS settlement date or receipt"
                    );
                    validate(secid, std::iter::once(day), row.ts_init, &row.source_sha256)?;
                    Ok((day, row.instrument_id))
                })
            }

            fn valuation_price(
                &self,
                effective: UnixNanos,
                as_of: UnixNanos,
            ) -> anyhow::Result<Decimal> {
                let id = self.instrument_id.to_string();
                let secid = id
                    .strip_suffix($suffix)
                    .context("invalid ISS derivative identifier")?;
                let day = Timestamp::from_nanosecond(i128::from(effective.as_u64()))?
                    .to_zoned(TimeZone::get("Europe/Moscow")?)
                    .date();
                anyhow::ensure!(
                    day.to_string() == self.trade_date,
                    "valuation time outside ISS trade date"
                );
                anyhow::ensure!(
                    self.ts_event == self.ts_init
                        && effective <= self.ts_init
                        && self.ts_init <= as_of,
                    "invalid or unavailable ISS receipt"
                );
                validate(
                    secid,
                    std::iter::once(day),
                    self.ts_init,
                    &self.source_sha256,
                )?;
                self.settle_price.context("missing ISS settlement price")
            }

            /// Convert the published price of one contract to indicative RUB kopecks.
            ///
            /// Supply dated point terms in the original quotation currency and, for
            /// foreign ticks, the precise Moscow fixing at the valuation instant.
            /// This estimate does not establish a broker tick or post margin.
            ///
            /// # Errors
            /// Returns an error if inputs are unavailable, inconsistent or overflow.
            pub fn indicative_price_kopecks(
                &self,
                book: &TermsBook,
                effective: UnixNanos,
                as_of: UnixNanos,
                fixing: Option<&MoexIndicativeRate>,
            ) -> anyhow::Result<i128> {
                let points = self.valuation_price(effective, as_of)?;
                let (step, tick, rate) = self.indicative_factors(book, effective, as_of, fixing)?;
                indicative_kopecks(points, step, tick, rate)
            }

            fn indicative_factors(
                &self,
                book: &TermsBook,
                effective: UnixNanos,
                as_of: UnixNanos,
                fixing: Option<&MoexIndicativeRate>,
            ) -> anyhow::Result<(Decimal, Decimal, Decimal)> {
                let terms = book.resolve(self.instrument_id, effective, as_of)?.money;
                let QuoteConvention::Points { tick_value } = terms.quotation else {
                    anyhow::bail!("expected derivative point terms");
                };
                let rate = match (terms.currency.code.as_str(), fixing) {
                    ("RUB", None) => Decimal::ONE,
                    ("RUB", Some(_)) | (_, None) => {
                        anyhow::bail!("unexpected or missing currency fixing")
                    }
                    (base, Some(row)) => {
                        let stamp = Timestamp::from_nanosecond(i128::from(effective.as_u64()))?
                            .to_zoned(TimeZone::get("Europe/Moscow")?);
                        anyhow::ensure!(
                            row.base_currency == base
                                && row.trade_date == self.trade_date
                                && row.trade_time == stamp.time().to_string()
                                && matches!(row.clearing.as_str(), "mc" | "tc")
                                && row.ts_event == row.ts_init
                                && effective <= row.ts_init
                                && row.ts_init <= as_of,
                            "unavailable or mismatched indicative fixing"
                        );
                        indicative::validate_base(base)?;
                        daily::validate_digest(&row.source_sha256)?;
                        row.rate
                    }
                };
                Ok((terms.price_increment, tick_value, rate))
            }

            fn settlement_pair(
                &self,
                previous: &Self,
                effective: (UnixNanos, UnixNanos),
                as_of: UnixNanos,
            ) -> anyhow::Result<(Decimal, Decimal)> {
                anyhow::ensure!(
                    self.instrument_id == previous.instrument_id
                        && previous.trade_date < self.trade_date
                        && effective.0 < effective.1,
                    "expected ordered settlement dates for one instrument"
                );
                let prior = previous.valuation_price(effective.0, as_of)?;
                let current = self.valuation_price(effective.1, as_of)?;
                Ok((prior, current))
            }

            /// Estimate the opening position component of indicative VM in RUB kopecks.
            ///
            /// Supply consecutive settlements of one issue and a signed contract count.
            /// Both prices use the current point value and fixing. Excludes trades,
            /// funding and fees. For options this applies only to margined contracts.
            ///
            /// # Errors
            /// Returns an error if observations conflict, terms are missing or units are
            /// incompatible, the fixing is unavailable or arithmetic overflows.
            pub fn indicative_position_kopecks(
                &self,
                previous: &Self,
                book: &TermsBook,
                contracts: i64,
                effective: (UnixNanos, UnixNanos),
                as_of: UnixNanos,
                fixing: Option<&MoexIndicativeRate>,
            ) -> anyhow::Result<i128> {
                let (prior, current) = self.settlement_pair(previous, effective, as_of)?;
                let old = book.resolve(self.instrument_id, effective.0, as_of)?.money;
                let new = book.resolve(self.instrument_id, effective.1, as_of)?.money;
                anyhow::ensure!(
                    matches!(old.quotation, QuoteConvention::Points { .. })
                        && old.currency == new.currency
                        && old.quantity_increment == Decimal::ONE
                        && new.quantity_increment == Decimal::ONE
                        && old.lot_size == new.lot_size,
                    "incompatible indicative position terms"
                );
                let (step, tick, rate) =
                    self.indicative_factors(book, effective.1, as_of, fixing)?;
                let opening = indicative_kopecks(prior, step, tick, rate)?;
                let closing = indicative_kopecks(current, step, tick, rate)?;
                closing
                    .checked_sub(opening)
                    .and_then(|amount| amount.checked_mul(i128::from(contracts)))
                    .context("indicative position overflow")
            }

            /// Revalue a constant signed position between two published settlement prices.
            ///
            /// Supply the monetary terms and effective times for each Moscow trade date.
            /// Only terms visible at `as_of` are eligible. This price component excludes
            /// funding, dividends and fees and does not post a clearing event.
            ///
            /// # Errors
            ///
            /// Returns an error if the observations, position treatment, clocks, prices
            /// or terms are inconsistent, missing or unavailable.
            pub fn variation_margin(
                &self,
                previous: &Self,
                book: &TermsBook,
                treatment: PositionTreatment,
                contracts: i64,
                effective: (UnixNanos, UnixNanos),
                as_of: UnixNanos,
            ) -> anyhow::Result<ExactMoney> {
                let PositionTreatment::$treatment(formula) = treatment else {
                    anyhow::bail!("incompatible ISS variation margin treatment");
                };
                let (prior, current) = self.settlement_pair(previous, effective, as_of)?;
                let old = book.resolve(self.instrument_id, effective.0, as_of)?;
                let new = book.resolve(self.instrument_id, effective.1, as_of)?;
                variation_margin(
                    old.money,
                    new.money,
                    prior,
                    current,
                    Decimal::from(contracts),
                    formula,
                )
            }
        }
    };
}

daily_variation!(MoexFuturesSettlement, "-SPBFUT.MOEX", Futures);
daily_variation!(MoexOptionSettlement, "-SPBOPT.MOEX", MarginedOption);

impl IssFuturesHistory {
    /// Confirm a quarterly Si close against the caller's official Bank of Russia
    /// USD rate effective the next calendar day. The contract supplies the exact
    /// expiry instant. Receipt is the latest of all four inputs.
    ///
    /// # Errors
    /// Returns an error if issue terms, dates, clocks or prices disagree.
    pub fn si_expiration_close(
        &self,
        card: &MoexFuturesDescription,
        contract: &FuturesContract,
        usd_rub: Decimal,
        effective: Date,
        rate_received: UnixNanos,
        as_of: UnixNanos,
    ) -> anyhow::Result<InstrumentClose> {
        let (first, last) = card.trading_dates(as_of)?;
        let zone = TimeZone::get("Europe/Moscow")?;
        let day = |at: UnixNanos| -> anyhow::Result<Date> {
            Ok(Timestamp::from_nanosecond(i128::from(at.as_u64()))?
                .to_zoned(zone.clone())
                .date())
        };
        let month = match last.month() {
            3 => 'H',
            6 => 'M',
            9 => 'U',
            12 => 'Z',
            _ => anyhow::bail!("expected a quarterly Si expiration"),
        };
        let expiry = contract.expiration_ns;
        anyhow::ensure!(
            card.asset_code == "Si"
                && card.face_unit == "RUB"
                && card.contract_lot == Decimal::from(1000)
                && card.last_delivery_date == card.last_trade_date
                && self.secid == format!("Si{month}{}", last.year() % 10)
                && contract.id == card.instrument_id
                && contract.currency == Currency::RUB()
                && contract.multiplier.as_decimal() == Decimal::ONE
                && contract.lot_size.as_decimal() == Decimal::ONE
                && contract.price_increment.as_decimal() == Decimal::ONE
                && contract.activation_ns < expiry
                && day(contract.activation_ns)? == first
                && day(expiry)? == last,
            "inconsistent Si contract terms or trading dates"
        );
        anyhow::ensure!(
            effective == last.tomorrow()?
                && day(rate_received)? >= last
                && rate_received <= as_of
                && contract.ts_event <= contract.ts_init
                && contract.ts_init <= as_of
                && self.received_at >= expiry,
            "unavailable Si close or inconsistent fixing date"
        );
        let rows = self.observations_for(card, as_of)?;
        let row = rows.last().context("missing final Si observation")?;
        let price = row.valuation_price(expiry, as_of)?;
        // https://www.moex.com/ru/derivatives/futures-on-currency/siz6
        let expected = usd_rub
            .checked_mul(card.contract_lot)
            .context("Si settlement price overflow")?
            .round_dp_with_strategy(0, rust_decimal::RoundingStrategy::MidpointAwayFromZero);
        anyhow::ensure!(
            usd_rub > Decimal::ZERO
                && usd_rub.normalize().scale() <= 4
                && price > Decimal::ZERO
                && price == expected,
            "Si settlement conflicts with the official USD rate"
        );
        Ok(InstrumentClose::new(
            contract.id,
            Price::from_decimal_dp(price, contract.price_precision)?,
            InstrumentCloseType::ContractExpired,
            expiry,
            row.ts_init.max(rate_received).max(contract.ts_init),
        ))
    }

    /// Bind an entire page to one visible contract, including archived pages.
    ///
    /// # Errors
    /// Returns an error if the identity, visibility or any trading date conflicts.
    pub fn observations_for(
        &self,
        card: &MoexFuturesDescription,
        as_of: UnixNanos,
    ) -> anyhow::Result<Vec<MoexFuturesSettlement>> {
        let (first, last) = card.trading_dates(as_of)?;
        anyhow::ensure!(
            card.instrument_id.to_string() == format!("{}-SPBFUT.MOEX", self.secid)
                && !self.received_at.is_zero()
                && self.received_at <= as_of
                && self
                    .rows
                    .iter()
                    .all(|row| (first..=last).contains(&row.trade_date)),
            "RFUD history conflicts with contract or observation clock"
        );
        let mut rows = self.observations()?;

        for row in &mut rows {
            row.ts_init = row.ts_init.max(card.ts_init);
            row.ts_event = row.ts_init;
        }
        Ok(rows)
    }

    /// Preserve the source receipt as both observation clocks for every daily row.
    ///
    /// # Errors
    /// Returns an error if the identity, dates, receipt or source digest is invalid.
    pub fn observations(&self) -> anyhow::Result<Vec<MoexFuturesSettlement>> {
        validate(
            &self.secid,
            self.rows.iter().map(|row| row.trade_date),
            self.received_at,
            &self.source_sha256,
        )?;
        let instrument_id = format!("{}-SPBFUT.MOEX", self.secid).parse()?;
        Ok(self
            .rows
            .iter()
            .map(|row| MoexFuturesSettlement {
                instrument_id,
                trade_date: row.trade_date.to_string(),
                settle_price: row.settle_price,
                swap_rate_rub: row.swap_rate_rub,
                swap_rate_curr: row.swap_rate_curr,
                open_position: row.open_position,
                source_sha256: self.source_sha256.clone(),
                ts_event: self.received_at,
                ts_init: self.received_at,
            })
            .collect())
    }
}

impl IssOptionHistory {
    /// Bind an entire page to one visible contract, including archived pages.
    ///
    /// # Errors
    /// Returns an error if the identity, visibility or any trading date conflicts.
    pub fn observations_for(
        &self,
        card: &MoexOptionDescription,
        as_of: UnixNanos,
    ) -> anyhow::Result<Vec<MoexOptionSettlement>> {
        let (first, last) = card.coverage(as_of)?;
        anyhow::ensure!(
            card.instrument_id.to_string() == format!("{}-SPBOPT.MOEX", self.secid)
                && !self.received_at.is_zero()
                && self.received_at <= as_of
                && self
                    .rows
                    .iter()
                    .all(|row| (first..=last).contains(&row.trade_date)),
            "ROPD history conflicts with contract or observation clock"
        );
        let mut rows = self.observations()?;

        for row in &mut rows {
            row.ts_init = row.ts_init.max(card.ts_init);
            row.ts_event = row.ts_init;
        }
        Ok(rows)
    }

    /// Preserve the source receipt as both observation clocks for every daily row.
    ///
    /// # Errors
    /// Returns an error if the identity, dates, receipt or source digest is invalid.
    pub fn observations(&self) -> anyhow::Result<Vec<MoexOptionSettlement>> {
        validate(
            &self.secid,
            self.rows.iter().map(|row| row.trade_date),
            self.received_at,
            &self.source_sha256,
        )?;
        let instrument_id = format!("{}-SPBOPT.MOEX", self.secid).parse()?;
        Ok(self
            .rows
            .iter()
            .map(|row| MoexOptionSettlement {
                instrument_id,
                trade_date: row.trade_date.to_string(),
                settle_price: row.settle_price,
                theoretical_price: row.theoretical_price,
                traded_close: row.traded_close,
                open_position: row.open_position,
                volume: row.volume,
                num_trades: row.num_trades,
                source_sha256: self.source_sha256.clone(),
                ts_event: self.received_at,
                ts_init: self.received_at,
            })
            .collect())
    }
}

#[cfg(all(test, feature = "arrow"))]
mod tests {
    use arrow::datatypes::DataType;
    use nautilus_serialization::arrow::{ArrowSchemaProvider, timestamp_data_type};
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn latest_visible_settlement_preserves_withdrawals_and_other_contracts() {
        let at = 1_800_000_000_000_000_000_u64;
        let first = MoexFuturesSettlement {
            instrument_id: InstrumentId::from("SiZ6-SPBFUT.MOEX"),
            trade_date: "2026-12-17".into(),
            settle_price: Some(Decimal::from(83285)),
            swap_rate_rub: None,
            swap_rate_curr: None,
            open_position: None,
            source_sha256: "a".repeat(64),
            ts_event: at.into(),
            ts_init: at.into(),
        };
        let mut other = first.clone();
        other.instrument_id = InstrumentId::from("SiH7-SPBFUT.MOEX");
        let mut withdrawn = first.clone();
        withdrawn.settle_price = None;
        withdrawn.ts_init = (at + 1).into();
        withdrawn.ts_event = withdrawn.ts_init;
        withdrawn.source_sha256 = "b".repeat(64);
        let rows = [withdrawn.clone(), first.clone(), other.clone()];
        let select = MoexFuturesSettlement::latest_visible;
        assert_eq!(
            select(&rows, at.into()).unwrap(),
            vec![other.clone(), first]
        );
        assert_eq!(
            select(&rows, (at + 1).into()).unwrap(),
            vec![other, withdrawn]
        );
    }

    #[rstest]
    #[case::down("83.2852", 83285, true)]
    #[case::tie("83.2855", 83286, true)]
    #[case::wrong_price("83.2855", 83285, false)]
    #[case::invalid_scale("83.28501", 83285, false)]
    #[case::negative("-83.2852", 83285, false)]
    fn si_close_checks_final_rate_and_receipts(
        #[case] usd_rub: Decimal,
        #[case] price: i64,
        #[case] accepted: bool,
    ) {
        use crate::moex::FuturesSettlement;

        let expiry = 1_797_523_200_000_000_000_u64;
        let archived = expiry + 86_400_000_000_000;
        let mut contract = nautilus_model::instruments::stubs::futures_contract_es(
            Some((expiry - 86_400_000_000_000).into()),
            Some(expiry.into()),
        );
        contract.id = InstrumentId::from("SiZ6-SPBFUT.MOEX");
        contract.currency = Currency::RUB();
        contract.price_precision = 0;
        contract.price_increment = Price::from("1");
        let card = MoexFuturesDescription {
            instrument_id: contract.id,
            asset_code: "Si".into(),
            face_unit: "RUB".into(),
            quotation: "RUB".into(),
            contract_lot: Decimal::from(1000),
            listed_from: "2026-12-16".into(),
            first_trade_date: "2026-12-16".into(),
            last_trade_date: "2026-12-17".into(),
            last_delivery_date: "2026-12-17".into(),
            source_sha256: "a".repeat(64),
            ts_event: (archived + 2).into(),
            ts_init: (archived + 2).into(),
        };
        let history = IssFuturesHistory {
            secid: "SiZ6".into(),
            received_at: (archived + 1).into(),
            source_sha256: "b".repeat(64),
            rows: vec![FuturesSettlement {
                trade_date: "2026-12-17".parse().unwrap(),
                settle_price: Some(Decimal::from(price)),
                swap_rate_rub: None,
                swap_rate_curr: None,
                open_position: Some(0),
            }],
        };
        let effective = "2026-12-18".parse().unwrap();
        let receipt = (archived + 3).into();
        let result =
            history.si_expiration_close(&card, &contract, usd_rub, effective, receipt, receipt);
        assert_eq!(result.is_ok(), accepted, "{result:?}");

        if accepted {
            let close = result.unwrap();
            assert_eq!(close.close_price.as_decimal(), Decimal::from(price));
            assert_eq!(close.ts_event, contract.expiration_ns);
            assert_eq!(close.ts_init, receipt);
            assert_eq!(close.close_type, InstrumentCloseType::ContractExpired);
            assert!(
                history
                    .si_expiration_close(
                        &card,
                        &contract,
                        usd_rub,
                        effective,
                        receipt,
                        card.ts_init
                    )
                    .is_err()
            );
        }
    }

    #[rstest]
    #[case("48895", "1", "0.001", "82.081", 401_330)]
    #[case("48895", "1", "0.001", "83.0028", 405_829)]
    #[case("-1", "2", "0.00999", "1", -1)]
    #[case("1", "2", "0.0099899999999999999999999999", "1", 0)]
    fn rounds_unit_before_indicative_price(
        #[case] points: Decimal,
        #[case] step: Decimal,
        #[case] tick: Decimal,
        #[case] rate: Decimal,
        #[case] expected: i128,
    ) {
        assert_eq!(
            indicative_kopecks(points, step, tick, rate).unwrap(),
            expected
        );
    }

    #[rstest]
    fn rejects_invalid_indicative_factors_and_overflow() {
        let one = Decimal::ONE;
        let zero = Decimal::ZERO;
        assert!(indicative_kopecks(one, zero, one, one).is_err());
        assert!(indicative_kopecks(one, one, -one, one).is_err());
        assert!(indicative_kopecks(one, one, one, zero).is_err());
        assert!(indicative_kopecks(Decimal::MAX, one, Decimal::MAX, one).is_err());
    }

    #[rstest]
    fn settlement_schemas_keep_exact_amounts_and_nanosecond_clocks() {
        let futures = MoexFuturesSettlement::get_schema(None);
        let options = MoexOptionSettlement::get_schema(None);

        for (schema, amounts) in [
            (futures, ["settle_price", "swap_rate_rub", "swap_rate_curr"]),
            (
                options,
                ["settle_price", "theoretical_price", "traded_close"],
            ),
        ] {
            for name in amounts {
                assert_eq!(
                    schema.field_with_name(name).unwrap().data_type(),
                    &DataType::Utf8
                );
            }

            for name in ["ts_event", "ts_init"] {
                assert_eq!(
                    schema.field_with_name(name).unwrap().data_type(),
                    &timestamp_data_type()
                );
            }
        }
    }
}

//! Structured note reference terms. A broker UID identifies a listing even when
//! several records share the same position, ticker or ISIN.

mod prices;

use std::collections::HashSet;

use anyhow::Context;
use jiff::Timestamp;
use nautilus_core::{UnixNanos, datetime::try_datetime_to_unix_nanos};
pub use prices::{NotePriceSource, StructuredNotePrice};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{Value, json};

use super::{CatalogMoney, optional_quotation, quotation};
use crate::{
    common::segment,
    tbank::{InstrumentKind, TBankClient},
};

/// Published terms, without inferring an exchange, payoff or execution permission.
#[derive(Clone, Debug)]
pub struct StructuredNote {
    pub uid: String,
    pub position_uid: String,
    pub ticker: String,
    pub class_code: String,
    pub figi: String,
    pub isin: String,
    pub name: String,
    pub real_exchange: String,
    pub exchange: String,
    pub kind: String,
    pub issue_kind: String,
    pub currency: String,
    pub nominal: Option<Decimal>,
    pub lot_size: u32,
    pub price_increment: Option<Decimal>,
    pub placement_ns: Option<UnixNanos>,
    pub initial_fixing_ns: Option<UnixNanos>,
    pub maturity_ns: UnixNanos,
    pub safety_barrier_percent: Decimal,
    pub observation_principle: String,
    pub observation_frequency: String,
    pub portfolio_logic: String,
    pub coupon_period_base: String,
    pub coupon_saving: bool,
    pub basic_assets: Vec<NoteAsset>,
    pub yields: Vec<NoteYield>,
    pub qualified_only: bool,
    pub required_tests: Vec<String>,
    pub api_trade_available: bool,
    pub buy_available: bool,
    pub sell_available: bool,
    pub trading_status: String,
}

/// A published underlying. A zero initial fixing gives no usable price.
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NoteAsset {
    pub uid: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, deserialize_with = "optional_quotation")]
    pub initial_price: Option<Decimal>,
}

/// One annual yield component in the broker's original units.
#[derive(Clone, Debug, Deserialize)]
pub struct NoteYield {
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(deserialize_with = "quotation")]
    pub value: Decimal,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
    uid: String,
    position_uid: String,
    ticker: String,
    class_code: String,
    figi: String,
    isin: String,
    name: String,
    real_exchange: String,
    exchange: String,
    #[serde(rename = "type")]
    kind: String,
    issue_kind: String,
    currency: String,
    nominal: CatalogMoney,
    lot: u32,
    #[serde(default, deserialize_with = "optional_quotation")]
    min_price_increment: Option<Decimal>,
    placement_date: Option<Timestamp>,
    initial_price_fixing_date: Option<Timestamp>,
    maturity_date: Timestamp,
    #[serde(deserialize_with = "quotation")]
    safety_barrier: Decimal,
    observation_principle: String,
    observation_frequency: String,
    logic_portfolio: String,
    coupon_period_base: String,
    coupon_saving_flag: bool,
    basic_assets: Vec<NoteAsset>,
    #[serde(rename = "yield")]
    yields: Vec<NoteYield>,
    for_qual_investor_flag: bool,
    required_tests: Vec<String>,
    api_trade_available_flag: bool,
    buy_available_flag: bool,
    sell_available_flag: bool,
    trading_status: String,
}

impl StructuredNote {
    /// Decode the complete `StructuredNotes` response in broker order.
    ///
    /// # Errors
    /// Returns an error if identities repeat or published terms are inconsistent.
    pub fn from_catalog(response: Value) -> anyhow::Result<Vec<Self>> {
        #[derive(Deserialize)]
        struct Response {
            instruments: Vec<Row>,
        }
        let response: Response = serde_json::from_value(response)?;
        let mut seen = HashSet::new();
        let mut listings = Vec::with_capacity(response.instruments.len());
        for row in response.instruments {
            anyhow::ensure!(
                seen.insert(row.uid.clone()),
                "duplicate structured note UID"
            );
            listings.push(Self::decode(row)?);
        }
        Ok(listings)
    }

    fn from_lookup(uid: &str, mut response: Value) -> anyhow::Result<Self> {
        let row: Row = serde_json::from_value(
            response
                .get_mut("instrument")
                .context("missing structured note")?
                .take(),
        )?;
        anyhow::ensure!(row.uid == uid, "structured note UID mismatch");
        Self::decode(row)
    }

    fn decode(mut row: Row) -> anyhow::Result<Self> {
        segment(&row.uid)?;
        segment(&row.position_uid)?;
        segment(&row.figi)?;
        anyhow::ensure!(
            [
                &row.ticker,
                &row.class_code,
                &row.isin,
                &row.name,
                &row.kind,
                &row.real_exchange
            ]
            .iter()
            .all(|s| !s.trim().is_empty()),
            "incomplete structured note identity"
        );
        anyhow::ensure!(
            row.currency.len() == 3
                && row.currency.bytes().all(|b| b.is_ascii_alphabetic())
                && row.currency.eq_ignore_ascii_case(&row.nominal.currency)
                && row.nominal.amount >= Decimal::ZERO
                && row.lot > 0
                && row.min_price_increment.is_none_or(|v| v >= Decimal::ZERO)
                && row.safety_barrier >= Decimal::ZERO,
            "invalid structured note economics"
        );
        anyhow::ensure!(
            row.placement_date
                .is_none_or(|date| date <= row.maturity_date)
                && row
                    .initial_price_fixing_date
                    .is_none_or(|date| date <= row.maturity_date),
            "invalid structured note dates"
        );
        let mut seen = HashSet::new();

        for asset in &mut row.basic_assets {
            segment(&asset.uid)?;
            anyhow::ensure!(
                seen.insert(&asset.uid)
                    && !asset.kind.trim().is_empty()
                    && asset.initial_price.is_none_or(|p| p >= Decimal::ZERO),
                "invalid structured note underlying"
            );
            asset.initial_price = asset.initial_price.filter(|p| !p.is_zero());
        }
        anyhow::ensure!(
            row.yields.iter().all(|y| !y.kind.trim().is_empty()),
            "missing structured note yield type"
        );
        Ok(Self {
            uid: row.uid,
            position_uid: row.position_uid,
            ticker: row.ticker,
            class_code: row.class_code,
            figi: row.figi,
            isin: row.isin,
            name: row.name,
            real_exchange: row.real_exchange,
            exchange: row.exchange,
            kind: row.kind,
            issue_kind: row.issue_kind,
            currency: row.currency.to_ascii_uppercase(),
            nominal: (!row.nominal.amount.is_zero()).then_some(row.nominal.amount),
            lot_size: row.lot,
            price_increment: row.min_price_increment.filter(|v| !v.is_zero()),
            placement_ns: row
                .placement_date
                .map(try_datetime_to_unix_nanos)
                .transpose()?,
            initial_fixing_ns: row
                .initial_price_fixing_date
                .map(try_datetime_to_unix_nanos)
                .transpose()?,
            maturity_ns: try_datetime_to_unix_nanos(row.maturity_date)?,
            safety_barrier_percent: row.safety_barrier,
            observation_principle: row.observation_principle,
            observation_frequency: row.observation_frequency,
            portfolio_logic: row.logic_portfolio,
            coupon_period_base: row.coupon_period_base,
            coupon_saving: row.coupon_saving_flag,
            basic_assets: row.basic_assets,
            yields: row.yields,
            qualified_only: row.for_qual_investor_flag,
            required_tests: row.required_tests,
            api_trade_available: row.api_trade_available_flag,
            buy_available: row.buy_available_flag,
            sell_available: row.sell_available_flag,
            trading_status: row.trading_status,
        })
    }
}

impl TBankClient {
    /// Read all listed and matured structured notes, including OTC issues.
    ///
    /// # Errors
    /// Returns an error if the request fails or the catalog contains invalid terms.
    pub async fn structured_notes(&self) -> anyhow::Result<Vec<StructuredNote>> {
        StructuredNote::from_catalog(
            self.instrument_catalog(InstrumentKind::StructuredNotes)
                .await?,
        )
    }

    /// Read the published terms for a single listing by broker UID.
    ///
    /// # Errors
    /// Returns an error if the request fails or the returned identity or terms are invalid.
    pub async fn structured_note_by_uid(&self, uid: &str) -> anyhow::Result<StructuredNote> {
        segment(uid)?;
        let response = self
            .post(
                "InstrumentsService",
                "StructuredNoteBy",
                json!({"idType":"INSTRUMENT_ID_TYPE_UID","id":uid}),
            )
            .await?;
        StructuredNote::from_lookup(uid, response)
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        financial::{
            DatedTerms, MarginRates, MoneyTerms, PublishedBondQuote, QuantityUnit, QuoteConvention,
            TermsBook,
        },
        types::Currency,
    };

    use super::*;

    fn note() -> Value {
        json!({
            "uid":"issue","positionUid":"position","ticker":"NOTE","classCode":"OCBR",
            "figi":"reference","isin":"ISIN","name":"Note","realExchange":"REAL_EXCHANGE_OTC",
            "exchange":"MOEX_STCKS","type":"non_deliverable","issueKind":"non_documentary",
            "currency":"usd","nominal":{"currency":"usd","units":"1000","nano":1},"lot":1,
            "maturityDate":"2030-01-01T00:00:00Z","safetyBarrier":{"units":"0"},
            "observationPrinciple":"OBSERVATION_PRINCIPLE_SINGLE_BASIC_ASSET_PERFORMANCE",
            "observationFrequency":"","logicPortfolio":"LOGIC_PORTFOLIO_CORRELATION",
            "couponPeriodBase":"","couponSavingFlag":false,"forQualInvestorFlag":true,
            "basicAssets":[{"uid":"asset","type":"ASSET_TYPE_INDEX","initialPrice":{"units":"0"}}],
            "yield":[{"type":"YIELD_TYPE_PARTICIPATION","value":{"units":"22","nano":500_000_001}}],
            "requiredTests":["structured_income_bonds"],"apiTradeAvailableFlag":false,
            "buyAvailableFlag":false,"sellAvailableFlag":false,"tradingStatus":"SECURITY_TRADING_STATUS_NOT_AVAILABLE_FOR_TRADING"
        })
    }

    #[rstest::rstest]
    fn catalog_retains_shared_positions_and_exact_note_terms() {
        let first = note();
        let mut second = first.clone();
        second["uid"] = json!("second");
        second["figi"] = json!("another");
        second["nominal"]["units"] = json!("0");
        second["nominal"]["nano"] = json!(0);
        second["basicAssets"][0]["initialPrice"] = json!({"nano":1});
        let rows = StructuredNote::from_catalog(json!({"instruments":[first,second]})).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].position_uid, rows[1].position_uid);
        assert_eq!(rows[0].nominal, Some(Decimal::new(1_000_000_000_001, 9)));
        assert_eq!(rows[0].safety_barrier_percent, Decimal::ZERO);
        assert_eq!(rows[0].yields[0].value, Decimal::new(22_500_000_001, 9));
        assert_eq!(rows[0].basic_assets[0].initial_price, None);
        assert_eq!(rows[1].nominal, None);
        assert_eq!(
            rows[1].basic_assets[0].initial_price,
            Some(Decimal::new(1, 9))
        );
        assert_eq!(rows[1].price_increment, None);
        assert_eq!(rows[1].real_exchange, "REAL_EXCHANGE_OTC");
        assert!(StructuredNote::from_catalog(json!({"instruments":[first,first]})).is_err());
    }

    #[rstest::rstest]
    #[case("uid",json!("different"))]
    #[case("nominal",json!({"currency":"rub","units":"1000"}))]
    #[case("placementDate",json!("2031-01-01T00:00:00Z"))]
    #[case("initialPriceFixingDate",json!("2031-01-01T00:00:00Z"))]
    #[case("safetyBarrier",json!({"nano":1_000_000_000}))]
    #[case("minPriceIncrement",json!({"nano":-1}))]
    #[case("basicAssets",json!([{"uid":"asset","type":"index"},{"uid":"asset","type":"index"}]))]
    #[case("yield",json!([{"type":"coupon","value":{"units":"2","nano":-1}}]))]
    fn lookup_rejects_conflicting_identity_or_terms(#[case] field: &str, #[case] change: Value) {
        let mut row = note();
        StructuredNote::from_lookup("issue", json!({"instrument":row})).unwrap();
        row[field] = change;
        assert!(StructuredNote::from_lookup("issue", json!({"instrument":row})).is_err());
    }
    fn price_note() -> StructuredNote {
        let mut row = note();
        row["placementDate"] = json!("1970-01-01T00:00:00.000000010Z");
        row["maturityDate"] = json!("1970-01-01T00:00:00.000000030Z");
        row["minPriceIncrement"] = json!({"nano":5_000_000});
        StructuredNote::from_lookup("issue", json!({"instrument":row})).unwrap()
    }

    fn price_row() -> Value {
        json!({"instrumentUid":"issue","classCode":"OCBR","ticker":"NOTE","figi":"reference",
            "price":{"units":"101","nano":5_000_000},"time":"1970-01-01T00:00:00.000000010Z",
            "lastPriceType":"LAST_PRICE_EXCHANGE"})
    }

    #[rstest::rstest]
    fn price_replay_checks_age_from_event_through_maturity() {
        let note = price_note();
        let response = json!({"lastPrices":[price_row()]});
        let rows = StructuredNotePrice::from_response(
            std::slice::from_ref(&note),
            NotePriceSource::Last,
            response.clone(),
            15.into(),
        )
        .unwrap();
        let row = &rows[0];
        let last = row.last_price(20.into(), 10).unwrap();
        assert_eq!(last.price.as_decimal(), Decimal::new(101_005, 3));
        assert_eq!(last.instrument, note.instrument_id().unwrap());
        assert_eq!(last.ts_event, UnixNanos::from(10));
        assert_eq!(last.ts_init, UnixNanos::from(15));
        assert!(row.last_price(14.into(), 10).is_err());
        assert!(row.last_price(21.into(), 10).is_err());
        assert!(row.last_price(29.into(), 20).is_ok());
        assert!(row.last_price(30.into(), 20).is_err());
        assert!(row.session_close(20.into(), 10).is_err());
        assert!(
            StructuredNotePrice::from_response(&[note], NotePriceSource::Last, response, 9.into())
                .is_err()
        );
    }

    #[rstest::rstest]
    fn close_replay_preserves_order_and_unavailable_rows() {
        let first = price_note();
        let mut second = first.clone();
        second.uid = "second".into();
        let notes = [first, second];
        let mut close = price_row();
        close.as_object_mut().unwrap().remove("lastPriceType");
        let empty =
            json!({"instrumentUid":"second","classCode":"OCBR","ticker":"NOTE","figi":"reference"});
        let replay = |data| {
            StructuredNotePrice::from_response(&notes, NotePriceSource::Close, data, 15.into())
        };
        let rows = replay(json!({"closePrices":[empty,close]})).unwrap();
        let event = rows[0].session_close(16.into(), 6).unwrap();
        assert_eq!(event.instrument_id, notes[0].instrument_id().unwrap());
        assert_eq!(event.ts_event, UnixNanos::from(10));
        assert_eq!(event.ts_init, UnixNanos::from(15));
        assert!(rows[0].last_price(16.into(), 6).is_err());
        assert_eq!(rows[1].uid(), "second");
        assert!(rows[1].reported_price().is_none());
        assert!(rows[1].session_close(16.into(), 6).is_err());
        assert!(replay(json!({"closePrices":[close]})).is_err());
        assert!(replay(json!({"closePrices":[close,close]})).is_err());
        assert!(replay(json!({"closePrices":[close,empty],"lastPrices":[]})).is_err());
        assert!(replay(json!([])).is_err());
    }

    #[rstest::rstest]
    #[case("figi",json!("different"))]
    #[case("instrumentUid",json!("other"))]
    #[case("ticker",json!("other"))]
    #[case("classCode",json!("other"))]
    #[case("lastPriceType",json!("LAST_PRICE_DEALER"))]
    #[case("time", Value::Null)]
    #[case("price", Value::Null)]
    #[case("price",json!({"units":"0"}))]
    #[case("price",json!({"units":"1","nano":-1}))]
    fn price_replay_rejects_malformed_rows(#[case] field: &str, #[case] value: Value) {
        let mut row = price_row();
        row[field] = value;
        assert!(
            StructuredNotePrice::from_response(
                &[price_note()],
                NotePriceSource::Last,
                json!({"lastPrices":[row]}),
                15.into()
            )
            .is_err()
        );
    }

    #[rstest::rstest]
    #[case(None, Some(10))]
    #[case(Some(Decimal::new(2, 2)), Some(10))]
    #[case(Some(Decimal::new(5, 3)), None)]
    #[case(Some(Decimal::new(5, 3)), Some(11))]
    fn price_replay_retains_unusable_terms_without_native_price(
        #[case] tick: Option<Decimal>,
        #[case] placement: Option<u64>,
    ) {
        let mut note = price_note();
        note.price_increment = tick;
        note.placement_ns = placement.map(UnixNanos::from);
        let rows = StructuredNotePrice::from_response(
            &[note],
            NotePriceSource::Last,
            json!({"lastPrices":[price_row()]}),
            15.into(),
        )
        .unwrap();
        assert_eq!(rows[0].reported_price(), Some(Decimal::new(101_005, 3)));
        assert!(rows[0].last_price(20.into(), 10).is_err());
    }
    fn valuation_case() -> (StructuredNotePrice, DatedTerms, PublishedBondQuote) {
        let mut note = price_note();
        note.nominal = Some(Decimal::from(1000));
        note.isin = "XS1234567890".into();
        let id = note.instrument_id().unwrap();
        let row = StructuredNotePrice::from_response(
            &[note],
            NotePriceSource::Last,
            json!({"lastPrices":[price_row()]}),
            15.into(),
        )
        .unwrap()
        .remove(0);
        let terms = DatedTerms {
            id: "basis".into(),
            instrument: id,
            effective_from: 10.into(),
            effective_to: Some(30.into()),
            available_at: 9.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency: Currency::USD(),
                lot_size: Decimal::ONE,
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(5, 3),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(1000),
                    nominal_currency: Currency::USD(),
                    nominal_fx: None,
                },
                margin: MarginRates::default(),
            },
        };
        let quote = PublishedBondQuote {
            instrument: id,
            terms_id: terms.id.clone(),
            trade_at: 20.into(),
            settlement_at: 22.into(),
            available_at: 19.into(),
            accrual_source_sha256: "b".repeat(64),
            clean_percent: Decimal::new(101_005, 3),
            accrued_per_bond: Decimal::new(25, 2),
        };
        (row, terms, quote)
    }

    #[rstest::rstest]
    fn note_valuation_distinguishes_unit_and_percent_terms() {
        let (row, mut terms, quote) = valuation_case();
        let book = TermsBook::new(vec![terms.clone()]).unwrap();
        let value = row
            .valuation(&book, Decimal::from(-2), 20.into(), 10)
            .unwrap();
        assert_eq!(value.currency, Currency::USD());
        assert_eq!(value.amount_nanos, -2_020_100_000_000);
        let bond = row.bond_mark(&book, &quote, 20.into(), 10).unwrap();
        assert_eq!(bond.id(), row.instrument_id());
        let mark = bond
            .consideration(&book, &quote, Decimal::from(2), QuantityUnit::Native)
            .unwrap();
        assert_eq!(mark.clean.amount_nanos, -value.amount_nanos);
        assert_eq!(mark.dirty().unwrap().amount_nanos, 2_020_600_000_000);
        terms.money.quotation = QuoteConvention::CurrencyPerUnit;
        let unit = TermsBook::new(vec![terms]).unwrap();
        assert_eq!(
            row.valuation(&unit, Decimal::from(2), 20.into(), 10)
                .unwrap()
                .amount_nanos,
            202_010_000_000
        );
        assert!(
            row.valuation(&unit, Decimal::new(1, 1), 20.into(), 10)
                .is_err()
        );
        assert!(row.bond_mark(&unit, &quote, 20.into(), 10).is_err());
    }

    #[rstest::rstest]
    #[case(10, 11)]
    #[case(15, 18)]
    #[case(20, 21)]
    #[case(21, 22)]
    fn note_valuation_rejects_revisions_between_event_and_settlement(
        #[case] start: u64,
        #[case] end: u64,
    ) {
        let (row, terms, quote) = valuation_case();
        let revision = DatedTerms {
            id: "changed".into(),
            effective_from: start.into(),
            effective_to: Some(end.into()),
            available_at: 14.into(),
            supersedes: Some(terms.id.clone()),
            ..terms.clone()
        };
        let book = TermsBook::new(vec![terms, revision]).unwrap();
        assert_eq!(
            row.valuation(&book, Decimal::ONE, 20.into(), 10).is_ok(),
            start > 20
        );
        assert!(row.bond_mark(&book, &quote, 20.into(), 10).is_err());
    }

    #[rstest::rstest]
    fn note_valuation_rejects_mismatched_listing_and_invisible_publications() {
        let (row, terms, mut quote) = valuation_case();
        let check = |t| {
            let book = TermsBook::new(vec![t]).unwrap();
            assert!(row.valuation(&book, Decimal::ONE, 20.into(), 10).is_err());
        };
        check(DatedTerms {
            available_at: 11.into(),
            ..terms.clone()
        });
        check(DatedTerms {
            effective_to: Some(20.into()),
            ..terms.clone()
        });
        check(DatedTerms {
            money: MoneyTerms {
                lot_size: Decimal::from(10),
                ..terms.money
            },
            ..terms.clone()
        });
        check(DatedTerms {
            money: MoneyTerms {
                price_increment: Decimal::new(1, 3),
                ..terms.money
            },
            ..terms.clone()
        });
        check(DatedTerms {
            money: MoneyTerms {
                quotation: QuoteConvention::Points {
                    tick_value: Decimal::ONE,
                },
                ..terms.money
            },
            ..terms.clone()
        });
        let book = TermsBook::new(vec![terms]).unwrap();
        quote.clean_percent = Decimal::ONE;
        assert!(row.bond_mark(&book, &quote, 20.into(), 10).is_err());
    }
}

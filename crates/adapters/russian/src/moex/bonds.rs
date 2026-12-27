//! Current MOEX ISS bond board and settlement-date reference data.
use std::collections::{HashMap, HashSet};

use anyhow::Context;
use jiff::civil::Date;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{identifiers::InstrumentId, types::Currency};
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{BASE, MAX_PAGE_BYTES, MoexIssClient, Table, board::exact_number, digest};
use crate::common::segment;

const ISS_INDEXED_NOMINAL: &str = "\u{418}\u{43d}\u{434}\u{435}\u{43a}\u{441}\u{438}\u{440}\u{43e}\u{432}\u{430}\u{43d}\u{43d}\u{44b}\u{439}";
const ISS_FIXED_NOMINAL: &str =
    "\u{424}\u{438}\u{43a}\u{441}\u{438}\u{440}\u{43e}\u{432}\u{430}\u{43d}\u{43d}\u{44b}\u{439}";

const LEGACY_WIDTH: usize = 12;
const COLUMNS: [&str; 14] = [
    "SECID",
    "BOARDID",
    "ISIN",
    "SECTYPE",
    "LOTSIZE",
    "MINSTEP",
    "STATUS",
    "FACEVALUE",
    "FACEUNIT",
    "ACCRUEDINT",
    "SETTLEDATE",
    "CURRENCYID",
    "FACEVALUEONSETTLEDATE",
    "FACEVALUE_TYPE",
];

#[derive(Deserialize)]
struct Response {
    securities: Table,
}

/// ISS amounts per bond. Accrued interest is in the settlement currency.
#[derive(Clone, Debug)]
pub struct BondListing {
    pub id: InstrumentId,
    pub isin: String,
    pub security_type: String,
    pub status: String,
    pub lot: u64,
    pub tick: Decimal,
    pub nominal: Decimal,
    pub nominal_currency: Currency,
    /// Separate from the displayed face value. Absent for legacy or incomplete responses.
    pub settlement_nominal: Option<Decimal>,
    /// Unspecified for archived boards without a face value type.
    pub indexed: Option<bool>,
    pub accrued: Decimal,
    pub settlement: Date,
    pub currency: Currency,
}

/// Board reference in exchange order with a unique lookup by native ID.
#[derive(Clone, Debug)]
pub struct IssBondBoard {
    pub(super) schedules: HashMap<InstrumentId, super::amortization::Schedule>,
    listings: Vec<BondListing>,
    index: HashMap<InstrumentId, usize>,
    received: UnixNanos,
    sha256: String,
}

fn currency(code: &str) -> anyhow::Result<Currency> {
    if code == "SUR" {
        return Ok(Currency::RUB());
    }
    anyhow::ensure!(
        code.len() == 3 && code.bytes().all(|b| b.is_ascii_uppercase()),
        "invalid ISS currency"
    );
    Ok(code.parse()?)
}

impl IssBondBoard {
    /// Decode a trusted board response without inferring any broker permissions.
    ///
    /// # Errors
    /// Returns an error if identity, settlement fields or price grids are missing or ambiguous.
    pub fn from_response(bytes: &[u8], received: UnixNanos, board: &str) -> anyhow::Result<Self> {
        segment(board)?;
        anyhow::ensure!(
            !received.is_zero() && bytes.len() <= MAX_PAGE_BYTES,
            "invalid ISS board evidence"
        );
        let table = serde_json::from_slice::<Response>(bytes)?.securities;
        anyhow::ensure!(
            (table.columns == COLUMNS || table.columns == COLUMNS[..LEGACY_WIDTH])
                && !table.data.is_empty(),
            "invalid ISS bond board"
        );
        let mut listings = Vec::new();
        let mut index = HashMap::new();
        let mut isins = HashSet::new();

        for row in &table.data {
            anyhow::ensure!(
                row.len() == table.columns.len(),
                "invalid ISS bond row width"
            );
            let field = |i: usize| row[i].as_str().context("missing ISS bond field");
            let ticker = field(0)?;
            let isin = field(2)?;
            let kind = field(3)?;
            let status = field(6)?;
            segment(ticker)?;
            segment(kind)?;
            segment(status)?;
            anyhow::ensure!(field(1)? == board, "ISS board mismatch");
            let id = format!("{ticker}-{board}.MOEX").parse::<InstrumentId>()?;
            anyhow::ensure!(
                isin.len() == 12
                    && isin
                        .bytes()
                        .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
                    && index.insert(id, listings.len()).is_none()
                    && isins.insert(isin),
                "invalid or duplicate ISS bond"
            );
            let lot = row[4].as_u64().context("invalid ISS bond lot")?;
            let tick = exact_number(&row[5])?;
            let nominal = exact_number(&row[7])?;
            let settlement_nominal = row
                .get(12)
                .filter(|v| !v.is_null())
                .map(exact_number)
                .transpose()?;
            let indexed = if row.len() == LEGACY_WIDTH {
                None
            } else {
                Some(match field(13)? {
                    ISS_INDEXED_NOMINAL => true,
                    ISS_FIXED_NOMINAL => false,
                    _ => anyhow::bail!("unknown ISS nominal type"),
                })
            };
            let accrued = exact_number(&row[9])?;
            let settlement = field(10)?.parse::<Date>()?;
            anyhow::ensure!(
                lot > 0
                    && tick > Decimal::ZERO
                    && nominal > Decimal::ZERO
                    && settlement_nominal.is_none_or(|value| value >= Decimal::ZERO)
                    && accrued >= Decimal::ZERO
                    && settlement.to_string() == field(10)?,
                "invalid ISS bond terms"
            );
            listings.push(BondListing {
                id,
                isin: isin.to_owned(),
                security_type: kind.to_owned(),
                status: status.to_owned(),
                lot,
                tick,
                nominal,
                settlement_nominal,
                indexed,
                nominal_currency: currency(field(8)?)?,
                accrued,
                settlement,
                currency: currency(field(11)?)?,
            });
        }
        Ok(Self {
            schedules: HashMap::new(),
            listings,
            index,
            received,
            sha256: digest(bytes),
        })
    }

    #[must_use]
    pub fn listings(&self) -> &[BondListing] {
        &self.listings
    }

    pub(crate) fn listing(&self, id: InstrumentId) -> anyhow::Result<&BondListing> {
        self.index
            .get(&id)
            .and_then(|i| self.listings.get(*i))
            .context("missing ISS bond listing")
    }

    #[must_use]
    pub const fn received_at(&self) -> UnixNanos {
        self.received
    }

    #[must_use]
    pub fn source_sha256(&self) -> &str {
        &self.sha256
    }
}

impl MoexIssClient {
    /// Retrieve current bond references and settlement dates for one board.
    ///
    /// # Errors
    /// Returns an error if the request fails or the board response is invalid.
    pub async fn bond_board(&self, board: &str) -> anyhow::Result<IssBondBoard> {
        segment(board)?;
        let mut url = Url::parse(&format!(
            "{BASE}engines/stock/markets/bonds/boards/{board}/securities.json"
        ))?;
        url.query_pairs_mut()
            .append_pair("iss.meta", "off")
            .append_pair("iss.only", "securities")
            .append_pair("securities.columns", &COLUMNS.join(","));
        let response = self.get_page(&url).await?;
        anyhow::ensure!(
            response.status.as_u16() == 200,
            "incomplete ISS board response"
        );
        IssBondBoard::from_response(
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
            board,
        )
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::{QuantityUnit, QuoteConvention, TermsBook};
    use serde_json::{Value, json};

    use super::*;

    fn parse(row: &Value, received: u64) -> anyhow::Result<IssBondBoard> {
        let data = json!({"securities":{"columns":COLUMNS,"data":[row]}});
        IssBondBoard::from_response(&serde_json::to_vec(&data)?, received.into(), "TQOB")
    }

    fn indexed() -> Value {
        json!([
            "SU52002RMFS1",
            "TQOB",
            "RU000A0ZYZ26",
            "3",
            1,
            0.001,
            "A",
            1786.33,
            "SUR",
            17.87,
            "1970-01-02",
            "SUR",
            1786.54,
            ISS_INDEXED_NOMINAL
        ])
    }

    #[rstest::rstest]
    fn early_face_requires_all_intervening_payments_and_explicit_settlement() {
        let attach = |face: u64, settlement: Value| {
            let code = "RU000A102GD1";
            let row = json!([
                code,
                "TQOB",
                code,
                "3",
                1,
                0.01,
                "A",
                face,
                "SUR",
                0,
                "1970-01-04",
                "SUR",
                settlement,
                ISS_FIXED_NOMINAL
            ]);
            let board = parse(&row, 100)?;
            let id = board.listings()[0].id;
            let payment = |date: &str, percent: u64| {
                json!([
                    code,
                    "example",
                    10000,
                    date,
                    face,
                    1000,
                    "RUB",
                    percent,
                    percent * 10,
                    percent * 10,
                    "amortization",
                    code,
                    "TQOB"
                ])
            };
            let response = json!({"amortizations":{
                "columns":["isin","name","issuevalue","amortdate","facevalue","initialfacevalue","faceunit","valueprc","value","value_rub","data_source","secid","primary_boardid"],
                "data":[payment("1970-01-02",10),payment("1970-01-03",20),payment("1970-02-01",70)]
            }});
            board.with_amortization(id, &serde_json::to_vec(&response)?, 110_u64.into())
        };
        let board = attach(700, json!(700)).unwrap();
        let terms = board.amortization_terms(board.listings()[0].id).unwrap();
        assert_eq!(terms.len(), 1);
        assert!(terms[0].supersedes.is_none());
        assert_eq!(terms[0].effective_from.as_u64(), 110);
        assert!(attach(700, Value::Null).is_err());
        assert!(attach(700, json!(900)).is_err());
        assert!(attach(900, json!(900)).is_err());
        assert!(attach(1000, json!(1000)).is_err());
    }

    #[rstest::rstest]
    fn indexed_principal_is_bounded_by_receipt_and_moscow_settlement_day() {
        let mut row = indexed();
        let boundary = 75_600_000_000_000_u64;
        let end = boundary + 86_400_000_000_000;

        for after in [178_654, 178_633, 178_612] {
            row[12] = serde_json::from_str(&Decimal::new(after, 2).to_string()).unwrap();
            let board = parse(&row, 100).unwrap();
            let listing = &board.listings()[0];
            assert_eq!(listing.nominal, Decimal::new(178_633, 2));
            assert_eq!(listing.settlement_nominal, Some(Decimal::new(after, 2)));
            let id = listing.id;
            let terms = board.indexed_terms(id).unwrap();
            assert_eq!(terms.len(), 2);
            assert!(terms.iter().all(|t| t.supersedes.is_none()));
            let book = TermsBook::new(terms).unwrap();
            let at = UnixNanos::from(100_u64);
            assert!(book.resolve(id, 99_u64.into(), at).is_err());
            assert!(book.resolve(id, boundary.into(), 99_u64.into()).is_err());
            for (time, expected) in [(boundary - 1, 178_633), (boundary, after), (end - 1, after)] {
                let t = book.resolve(id, time.into(), at).unwrap();
                let QuoteConvention::CleanPercent { nominal, .. } = t.money.quotation else {
                    panic!("expected a bond");
                };
                assert_eq!(nominal, Decimal::new(expected, 2));
                let consideration = t
                    .money
                    .bond_consideration(
                        Decimal::ONE_HUNDRED,
                        Decimal::ONE,
                        QuantityUnit::Native,
                        listing.accrued,
                    )
                    .unwrap();
                assert_eq!(
                    consideration.dirty().unwrap().amount_nanos,
                    i128::from(expected + 1787) * 10_000_000
                );
            }
            assert!(book.resolve(id, end.into(), at).is_err());
            let same = parse(&row, boundary + 5)
                .unwrap()
                .indexed_terms(id)
                .unwrap();
            assert_eq!(same.len(), 1);
            assert_eq!(same[0].effective_from.as_u64(), boundary + 5);
            assert!(parse(&row, end).unwrap().indexed_terms(id).is_err());
        }
    }

    #[rstest::rstest]
    fn indexed_settlement_rejects_missing_or_inconsistent_economics() {
        for (i, bad) in [
            (12, json!(-1)),
            (12, json!("1786.54")),
            (13, json!("other")),
            (13, Value::Null),
        ] {
            let mut row = indexed();
            row[i] = bad;
            assert!(parse(&row, 100).is_err());
        }

        for (i, bad) in [
            (8, json!("USD")),
            (11, json!("USD")),
            (12, Value::Null),
            (12, json!(0)),
            (13, json!(ISS_FIXED_NOMINAL)),
        ] {
            let mut row = indexed();
            row[i] = bad;
            let board = parse(&row, 100).unwrap();
            assert!(board.indexed_terms(board.listings()[0].id).is_err());
        }
    }
}

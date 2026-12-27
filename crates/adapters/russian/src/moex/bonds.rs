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
    pub(super) indexed_schedules: HashMap<InstrumentId, super::amortization::IndexedSchedule>,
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

fn selection(board: &str, ids: &[InstrumentId]) -> anyhow::Result<HashSet<InstrumentId>> {
    segment(board)?;
    let mut selected = HashSet::new();
    anyhow::ensure!(!ids.is_empty(), "empty ISS bond selection");
    for id in ids {
        let (ticker, code) = id
            .symbol
            .as_str()
            .rsplit_once('-')
            .context("board-qualified bond required")?;
        segment(ticker)?;
        anyhow::ensure!(
            id.venue.as_str() == "MOEX" && code == board && selected.insert(*id),
            "invalid or duplicate ISS bond selection"
        );
    }
    Ok(selected)
}

impl IssBondBoard {
    /// Decode a trusted board response without inferring any broker permissions.
    ///
    /// # Errors
    /// Returns an error if identity, settlement fields or price grids are missing or ambiguous.
    pub fn from_response(bytes: &[u8], received: UnixNanos, board: &str) -> anyhow::Result<Self> {
        Self::decode(bytes, received, board, None)
    }

    /// Decode selected issues in exchange order, retaining the original board digest.
    /// A null settlement date is allowed only outside the requested selection.
    ///
    /// # Errors
    /// Returns an error if IDs are missing, ambiguous or outside the board, or if
    /// selected settlement dates or board terms are invalid.
    pub fn from_response_for(
        bytes: &[u8],
        received: UnixNanos,
        board: &str,
        ids: &[InstrumentId],
    ) -> anyhow::Result<Self> {
        Self::decode(bytes, received, board, Some(&selection(board, ids)?))
    }

    fn decode(
        bytes: &[u8],
        received: UnixNanos,
        board: &str,
        selected: Option<&HashSet<InstrumentId>>,
    ) -> anyhow::Result<Self> {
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
        let mut seen = HashSet::new();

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
                    && seen.insert(id)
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
            let nominal_currency = currency(field(8)?)?;
            let currency = currency(field(11)?)?;
            anyhow::ensure!(
                lot > 0
                    && tick > Decimal::ZERO
                    && nominal > Decimal::ZERO
                    && settlement_nominal.is_none_or(|value| value >= Decimal::ZERO)
                    && accrued >= Decimal::ZERO,
                "invalid ISS bond terms"
            );
            let include = selected.is_none_or(|ids| ids.contains(&id));
            if !include && row[10].is_null() {
                continue;
            }
            let date = row[10]
                .as_str()
                .with_context(|| format!("missing ISS settlement date for {id}"))?;
            let settlement = date.parse::<Date>()?;
            anyhow::ensure!(settlement.to_string() == date, "invalid ISS bond terms");

            if !include {
                continue;
            }
            index.insert(id, listings.len());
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
                nominal_currency,
                accrued,
                settlement,
                currency,
            });
        }
        anyhow::ensure!(
            selected.is_none_or(|ids| ids.len() == listings.len()),
            "missing selected ISS bond"
        );
        Ok(Self {
            indexed_schedules: HashMap::new(),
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
        self.fetch_bond_board(board, None).await
    }

    /// Load only the requested issues from one authenticated board response.
    ///
    /// # Errors
    /// Returns an error if the selection is invalid or any requested issue lacks
    /// a complete settlement date or a unique identity.
    pub async fn bond_board_for(
        &self,
        board: &str,
        ids: &[InstrumentId],
    ) -> anyhow::Result<IssBondBoard> {
        let selected = selection(board, ids)?;
        self.fetch_bond_board(board, Some(&selected)).await
    }

    async fn fetch_bond_board(
        &self,
        board: &str,
        selected: Option<&HashSet<InstrumentId>>,
    ) -> anyhow::Result<IssBondBoard> {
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
        IssBondBoard::decode(
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
            board,
            selected,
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
    fn selected_board_isolates_only_missing_unrequested_dates() {
        let first = indexed();
        let mut second = first.clone();
        second[0] = json!("SU52003RMFS9");
        second[2] = json!("RU000A0ZYZ27");
        let a = InstrumentId::from("SU52002RMFS1-TQOB.MOEX");
        let b = InstrumentId::from("SU52003RMFS9-TQOB.MOEX");
        let encode = |rows: Value| {
            serde_json::to_vec(&json!({"securities":{"columns":COLUMNS,"data":rows}})).unwrap()
        };
        let parse = |bytes: &[u8], ids: &[InstrumentId]| {
            IssBondBoard::from_response_for(bytes, 10_u64.into(), "TQOB", ids)
        };
        let full = encode(json!([first, second]));
        assert_eq!(parse(&full, &[b, a]).unwrap().listings()[0].id, a);
        let mut pending = first;
        pending[10] = Value::Null;
        pending[12] = Value::Null;
        let partial = encode(json!([pending, second]));
        let board = parse(&partial, &[b]).unwrap();
        assert_eq!(board.source_sha256(), digest(&partial));
        assert_eq!(board.listings().len(), 1);
        assert!(board.listing(a).is_err());
        assert_eq!(board.listing(b).unwrap().id, b);
        assert!(IssBondBoard::from_response(&partial, 10_u64.into(), "TQOB").is_err());
        for ids in [
            vec![],
            vec![b, b],
            vec![a],
            vec![a, b],
            vec![InstrumentId::from("OTHER-TQOB.MOEX")],
            vec![InstrumentId::from("OTHER-TQCB.MOEX")],
        ] {
            assert!(parse(&partial, &ids).is_err());
        }

        for (index, value) in [
            (0, second[0].clone()),
            (2, second[2].clone()),
            (4, json!(0)),
            (10, json!("bad")),
        ] {
            let mut invalid = pending.clone();
            invalid[index] = value;
            assert!(parse(&encode(json!([invalid, second])), &[b]).is_err());
        }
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
    fn indexed_schedule_excludes_payments_through_settlement() {
        let board = parse(&indexed(), 100).unwrap();
        let id = board.listings()[0].id;
        let attach = |rows: Value| {
            let response = json!({"amortizations":{
                "columns":["isin","name","issuevalue","amortdate","facevalue","initialfacevalue","faceunit","valueprc","value","value_rub","data_source","secid","primary_boardid"],
                "data":rows
            }});
            board.clone().with_amortization(
                id,
                &serde_json::to_vec(&response).unwrap(),
                101_u64.into(),
            )
        };
        let maturity = json!([
            "RU000A0ZYZ26",
            "test",
            10000,
            "1971-01-01",
            1786.33,
            1000,
            "RUB",
            178.63,
            1786.33,
            1786.33,
            "maturity",
            "SU52002RMFS1",
            "TQOB"
        ]);
        let single = attach(json!([maturity])).unwrap();
        assert!(single.amortization_terms(id).is_none());
        let terms = single.indexed_terms(id).unwrap();
        assert_eq!(terms[0].available_at, UnixNanos::from(101_u64));
        assert_eq!(
            terms[1].effective_to,
            board.indexed_terms(id).unwrap()[1].effective_to
        );
        let mut first = maturity.clone();
        first[3] = json!("1970-01-03");
        first[7] = json!(50);
        first[8] = json!(500);
        first[9] = json!(500);
        first[10] = json!("amortization");
        let mut last = first.clone();
        last[3] = maturity[3].clone();
        let verified = attach(json!([first, last])).unwrap();
        assert_ne!(verified.indexed_schedule(id), single.indexed_schedule(id));

        for (index, invalid) in [
            (0, json!("RU000A0ZYZ27")),
            (3, json!("1970-01-02")),
            (3, last[3].clone()),
            (4, json!(1786.54)),
            (5, json!(999)),
            (6, json!("USD")),
            (7, json!(49)),
            (8, json!(499)),
            (9, Value::Null),
            (10, json!("maturity")),
            (12, json!("TQCB")),
        ] {
            let mut changed = first.clone();
            changed[index] = invalid;
            assert!(attach(json!([changed, last])).is_err());
        }
        assert!(attach(json!([first])).is_err());
        assert!(attach(json!([last, first])).is_err());
        assert!(attach(json!([maturity, maturity])).is_err());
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

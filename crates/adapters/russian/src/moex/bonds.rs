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

const COLUMNS: [&str; 12] = [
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
            table.columns == COLUMNS && !table.data.is_empty(),
            "invalid ISS bond board"
        );
        let mut listings = Vec::new();
        let mut index = HashMap::new();
        let mut isins = HashSet::new();

        for row in &table.data {
            anyhow::ensure!(row.len() == COLUMNS.len(), "invalid ISS bond row width");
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
            let accrued = exact_number(&row[9])?;
            let settlement = field(10)?.parse::<Date>()?;
            anyhow::ensure!(
                lot > 0
                    && tick > Decimal::ZERO
                    && nominal > Decimal::ZERO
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

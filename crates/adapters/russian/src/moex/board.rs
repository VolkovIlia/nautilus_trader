//! Current board reference data from the ISS stock shares market.
use std::collections::HashSet;

use anyhow::Context;
use nautilus_core::{UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{identifiers::InstrumentId, instruments::Equity};
use rust_decimal::Decimal;
use serde::Deserialize;
use url::Url;

use super::{BASE, MAX_PAGE_BYTES, MoexIssClient, Table, digest};
use crate::{common::segment, provider::TBankInstrumentUniverse, tbank::TBankClient};

const COLUMNS: [&str; 7] = [
    "SECID", "BOARDID", "ISIN", "SECTYPE", "LOTSIZE", "MINSTEP", "STATUS",
];

#[derive(Deserialize)]
struct Response {
    securities: Table,
}

/// One selected exchange listing. Status and type are ISS codes, not trading permissions.
#[derive(Clone, Debug)]
pub struct ShareListing {
    pub id: InstrumentId,
    pub isin: String,
    pub security_type: String,
    pub status: String,
    pub lot: u64,
    pub tick: Decimal,
}

/// Nonempty board selection in exchange order, with the original response digest.
#[derive(Clone, Debug)]
pub struct IssShareBoard {
    listings: Vec<ShareListing>,
    received: UnixNanos,
    sha256: String,
}

pub(super) fn exact_number(value: &serde_json::Value) -> anyhow::Result<Decimal> {
    let text = value
        .as_number()
        .context("missing ISS numeric field")?
        .to_string();

    if let Some((base, _)) = text.split_once(['e', 'E']) {
        // Reject an overprecise mantissa before parsing the exponent.
        Decimal::from_str_exact(base)?;
        return Ok(Decimal::from_scientific(&text)?);
    }
    Ok(Decimal::from_str_exact(&text)?)
}

fn validate(board: &str, types: &[String], statuses: &[String]) -> anyhow::Result<()> {
    segment(board)?;

    for codes in [types, statuses] {
        let mut seen = HashSet::new();
        anyhow::ensure!(!codes.is_empty(), "empty ISS selection filter");
        for code in codes {
            segment(code)?;
            anyhow::ensure!(seen.insert(code), "duplicate ISS selection code");
        }
    }
    Ok(())
}

impl IssShareBoard {
    /// Decode a trusted stock shares board response with explicit ISS type and status filters.
    ///
    /// # Errors
    /// Returns an error if the response is malformed, ambiguous or the selection is empty.
    pub fn from_response(
        bytes: &[u8],
        received: UnixNanos,
        board: &str,
        types: &[String],
        statuses: &[String],
    ) -> anyhow::Result<Self> {
        validate(board, types, statuses)?;
        anyhow::ensure!(
            !received.is_zero() && bytes.len() <= MAX_PAGE_BYTES,
            "invalid ISS board evidence"
        );
        let table = serde_json::from_slice::<Response>(bytes)?.securities;
        anyhow::ensure!(table.columns == COLUMNS, "unexpected ISS board columns");
        let mut listings = Vec::new();
        let mut ids = HashSet::new();
        let mut isins = HashSet::new();

        for row in &table.data {
            anyhow::ensure!(row.len() == COLUMNS.len(), "invalid ISS board row width");
            let field = |i: usize| row[i].as_str().context("missing ISS board field");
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
                    && ids.insert(id)
                    && isins.insert(isin),
                "invalid or duplicate ISS listing"
            );

            if !types.iter().any(|t| t == kind) || !statuses.iter().any(|s| s == status) {
                continue;
            }
            let lot = row[4].as_u64().context("invalid ISS lot")?;
            let tick = exact_number(&row[5])?;
            anyhow::ensure!(lot > 0 && tick > Decimal::ZERO, "invalid ISS share grid");
            listings.push(ShareListing {
                id,
                isin: isin.to_owned(),
                security_type: kind.to_owned(),
                status: status.to_owned(),
                lot,
                tick,
            });
        }
        anyhow::ensure!(!listings.is_empty(), "empty ISS board selection");
        Ok(Self {
            listings,
            received,
            sha256: digest(bytes),
        })
    }

    #[must_use]
    pub fn listings(&self) -> &[ShareListing] {
        &self.listings
    }

    #[must_use]
    pub const fn received_at(&self) -> UnixNanos {
        self.received
    }

    #[must_use]
    pub fn source_sha256(&self) -> &str {
        &self.sha256
    }

    fn verify(&self, equities: &[Equity]) -> anyhow::Result<()> {
        anyhow::ensure!(
            equities.len() == self.listings.len(),
            "incomplete T-Bank share selection"
        );

        for (row, equity) in self.listings.iter().zip(equities) {
            anyhow::ensure!(
                row.id == equity.id
                    && equity.isin.is_some_and(|isin| isin.as_str() == row.isin)
                    && equity
                        .lot_size
                        .is_some_and(|lot| lot.as_decimal() == Decimal::from(row.lot))
                    && equity.price_increment.as_decimal() == row.tick,
                "T-Bank share conflicts with ISS listing for {}",
                row.id
            );
        }
        Ok(())
    }
}

impl MoexIssClient {
    /// Discover a stock shares board by explicit ISS security types and statuses.
    ///
    /// # Errors
    /// Returns an error if the request fails or the selected listings cannot be verified.
    pub async fn share_board(
        &self,
        board: &str,
        types: &[String],
        statuses: &[String],
    ) -> anyhow::Result<IssShareBoard> {
        validate(board, types, statuses)?;
        let mut url = Url::parse(&format!(
            "{BASE}engines/stock/markets/shares/boards/{board}/securities.json"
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
        IssShareBoard::from_response(
            &response.body,
            get_atomic_clock_realtime().get_time_ns(),
            board,
            types,
            statuses,
        )
    }
}

impl TBankClient {
    /// Resolve all selected ISS listings through typed broker lookups and verify their grids.
    ///
    /// # Errors
    /// Returns an error if any share is unavailable or conflicts with the exchange reference.
    pub async fn moex_board_shares(
        &self,
        board: &IssShareBoard,
    ) -> anyhow::Result<(TBankInstrumentUniverse, Vec<Equity>)> {
        anyhow::ensure!(
            board.received <= get_atomic_clock_realtime().get_time_ns(),
            "future ISS board publication"
        );
        let ids = board.listings.iter().map(|row| row.id).collect::<Vec<_>>();
        let (provider, equities) = self.clone().with_direct_lookups().moex_shares(&ids).await?;
        board.verify(&equities)?;
        Ok((provider, equities))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::*;
    use crate::provider::tests::listing;

    fn row() -> Value {
        json!(["SBER", "TQBR", "RU0009029540", "1", 10, 0.01, "A"])
    }

    fn decode(rows: &Value) -> anyhow::Result<IssShareBoard> {
        let response = json!({"securities":{"columns":COLUMNS, "data":rows}});
        IssShareBoard::from_response(
            &serde_json::to_vec(&response)?,
            10.into(),
            "TQBR",
            &["1".into()],
            &["A".into()],
        )
    }

    #[rstest::rstest]
    fn selected_board_matches_every_native_equity_field() {
        let (_, equities) =
            TBankInstrumentUniverse::from_shares(vec![listing()], 10.into()).unwrap();
        let board = decode(&json!([row()])).unwrap();
        board.verify(&equities).unwrap();
        assert!(board.verify(&[]).is_err());

        for (index, value) in [
            (0, json!("SBERP")),
            (2, json!("RU0009029557")),
            (4, json!(1)),
            (5, json!(0.02)),
        ] {
            let mut changed = row();
            changed[index] = value;
            let board = decode(&json!([changed])).unwrap();
            assert!(board.verify(&equities).is_err());
        }
    }

    #[rstest::rstest]
    fn board_rejects_malformed_and_ambiguous_rows_before_selection() {
        for (index, value) in [
            (0, json!("../SBER")),
            (1, json!("TQTF")),
            (2, json!("bad")),
            (3, Value::Null),
            (4, json!(0)),
            (4, json!(1.5)),
            (5, json!(-1)),
            (6, Value::Null),
        ] {
            let mut changed = row();
            changed[index] = value;
            assert!(decode(&json!([changed])).is_err());
        }
        let mut hidden = row();
        hidden[6] = json!("N");
        assert!(decode(&json!([row(), hidden])).is_err());
        hidden[0] = json!("OTHER");
        assert!(decode(&json!([row(), hidden])).is_err());
        assert!(decode(&json!([row(), []])).is_err());
        assert!(decode(&json!([])).is_err());
    }
}

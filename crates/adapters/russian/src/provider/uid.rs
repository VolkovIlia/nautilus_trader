//! Resolve a broker instrument UID without guessing a trading board from the ticker.

use super::*;

pub(crate) struct UidListing {
    pub family: InstrumentFamily,
    pub id: InstrumentId,
    uid: String,
    position: String,
    figi: Option<String>,
    lot: u32,
    currency: String,
}

impl UidListing {
    fn decode(uid: &str, row: &Value) -> anyhow::Result<Self> {
        let identity = CatalogIdentity::deserialize(row)?;
        let id = identity.instrument_id()?;
        let kind = row["instrumentType"]
            .as_str()
            .context("missing instrument type")?;
        let family = crate::accounts::account_family(kind)?;
        let position = row["positionUid"]
            .as_str()
            .context("missing broker position UID")?;
        let lot = row["lot"].as_u64().context("missing broker lot")?;
        let currency = row["currency"]
            .as_str()
            .context("missing broker currency")?;
        let (ticker, board) = ticker_and_board(&id)?;
        segment(position)?;
        anyhow::ensure!(
            identity.uid == uid
                && identity.ticker == ticker
                && identity.class_code == board
                && id.venue.as_str() == "MOEX"
                && row["instrumentKind"]
                    == format!("INSTRUMENT_TYPE_{}", kind.to_ascii_uppercase())
                && lot > 0
                && !currency.is_empty(),
            "UID lookup returned a conflicting instrument"
        );
        let figi = identity.figi.filter(|v| !v.is_empty());
        if let Some(value) = &figi {
            segment(value)?;
        }
        Ok(Self {
            id,
            family,
            uid: identity.uid,
            position: position.to_owned(),
            figi,
            lot: u32::try_from(lot)?,
            currency: currency.to_owned(),
        })
    }

    pub(crate) fn check(&self, universe: &TBankInstrumentUniverse) -> anyhow::Result<()> {
        let manifest = universe.manifest(&self.id)?;
        let now = get_atomic_clock_realtime().get_time_ns();
        let book = universe.current_book();
        let terms = book.resolve(self.id, now, now)?;
        anyhow::ensure!(
            self.family == manifest.family
                && manifest.mapping.uid == self.uid
                && manifest.position_uid == self.position
                && manifest.mapping.lot_size == self.lot
                && universe.figi(self.id)? == self.figi.as_deref()
                && terms
                    .money
                    .currency
                    .code
                    .as_str()
                    .eq_ignore_ascii_case(&self.currency),
            "typed listing differs from instrument UID lookup"
        );
        Ok(())
    }
}

impl TBankClient {
    pub(crate) async fn listing_by_uid(&self, uid: &str) -> anyhow::Result<UidListing> {
        segment(uid)?;
        let response = self
            .post(
                "InstrumentsService",
                "GetInstrumentBy",
                json!({"idType":"INSTRUMENT_ID_TYPE_UID", "id":uid}),
            )
            .await?;
        UidListing::decode(uid, &response["instrument"])
    }

    /// Build a mixed selection in UID order. Each broker identity must match
    /// the independently loaded typed listing. Supply an account and maximum
    /// observation age in nanoseconds for foreign bond FX.
    ///
    /// # Errors
    /// Returns an error if UIDs are invalid, listings are ambiguous or terms conflict.
    pub async fn moex_instruments_by_uid(
        &self,
        uids: &[String],
        broker_fx: Option<(&str, u64)>,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        anyhow::ensure!(!uids.is_empty(), "empty UID selection");
        let mut seen = HashSet::new();

        for uid in uids {
            segment(uid)?;
            anyhow::ensure!(seen.insert(uid), "duplicate instrument UID");
        }

        if let Some((account, age)) = broker_fx {
            self.scoped_account(account)?;
            anyhow::ensure!(
                (1..=120_000_000_000).contains(&age),
                "invalid bond FX age budget"
            );
        }
        let mut listings = Vec::with_capacity(uids.len());
        let mut selection = Vec::with_capacity(uids.len());
        for uid in uids {
            let row = self.listing_by_uid(uid).await?;
            selection.push((row.family, row.id));
            listings.push(row);
        }
        let universe = match broker_fx {
            Some((account, age)) => {
                self.moex_instruments_with_broker_fx(&selection, account, age)
                    .await?
            }
            None => self.moex_instruments(&selection).await?,
        };

        for row in listings {
            row.check(&universe)?;
        }
        Ok(universe)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::provider::tests::listing;

    #[rstest::rstest]
    #[case("uid", json!("other"))]
    #[case("positionUid", json!("new"))]
    #[case("instrumentKind", json!("INSTRUMENT_TYPE_ETF"))]
    #[case("instrumentType", json!("bond"))]
    #[case("classCode", json!("TQTF"))]
    #[case("realExchange", json!("REAL_EXCHANGE_RTS"))]
    #[case("figi", json!("other"))]
    #[case("currency", json!("usd"))]
    #[case("lot", json!(1))]
    fn uid_selection_authenticates_the_typed_listing(#[case] field: &str, #[case] value: Value) {
        let mut row = listing();
        row["instrumentType"] = json!("share");
        row["instrumentKind"] = json!("INSTRUMENT_TYPE_SHARE");
        row["figi"] = json!("FIGI");
        let (universe, _) =
            TBankInstrumentUniverse::from_shares(vec![row.clone()], 10.into()).unwrap();
        let check =
            |input: &Value| UidListing::decode("uid", input).and_then(|item| item.check(&universe));
        check(&row).unwrap();
        row[field] = value;
        assert!(check(&row).is_err());
    }
}

//! Account discovery includes previously traded listings without inferring any fills.

use std::time::Duration;

use jiff::Timestamp;
use nautilus_core::datetime::try_datetime_to_unix_nanos;

use super::{derivatives::inventory_selection, *};
use crate::provider::UidListing;

pub(crate) fn account_family(kind: &str) -> anyhow::Result<InstrumentFamily> {
    [
        InstrumentFamily::Share,
        InstrumentFamily::Fund,
        InstrumentFamily::Currency,
        InstrumentFamily::Bond,
        InstrumentFamily::Future,
        InstrumentFamily::Option,
    ]
    .into_iter()
    .find(|&family| family_name(family) == kind)
    .context("unsupported account instrument family")
}

#[derive(Debug, Eq, PartialEq)]
struct TradedListing {
    family: InstrumentFamily,
    uid: String,
    position: String,
    figi: Option<String>,
}

impl TradedListing {
    fn check(&self, id: InstrumentId, universe: &TBankInstrumentUniverse) -> anyhow::Result<()> {
        anyhow::ensure!(
            universe.id_by_uid(&self.uid)? == id
                && universe.position_uid(id)? == self.position
                && (self.figi.is_none() || universe.figi(id)? == self.figi.as_deref()),
            "historical listing differs from current broker identity"
        );
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OperationIdentity {
    broker_account_id: String,
    id: String,
    state: String,
    date: Timestamp,
    #[serde(rename = "type")]
    kind: String,
    #[serde(flatten)]
    listing: ListingEvidence,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ListingEvidence {
    instrument_uid: Option<String>,
    position_uid: Option<String>,
    figi: Option<String>,
    ticker: Option<String>,
    class_code: Option<String>,
    instrument_type: Option<String>,
}

impl ListingEvidence {
    pub(crate) fn check_legacy_symbol(&self, id: InstrumentId) -> anyhow::Result<()> {
        let ticker = self.ticker.as_deref().filter(|v| !v.is_empty());
        let board = self.class_code.as_deref().filter(|v| !v.is_empty());

        if ticker.is_some() || board.is_some() {
            let (symbol, class) = crate::provider::ticker_and_board(&id)?;
            anyhow::ensure!(
                ticker.is_none_or(|value| value == symbol)
                    && board.is_none_or(|value| value == class),
                "historical order listing changed"
            );
        }
        Ok(())
    }

    // Operations, fees and order states can omit different fields. Check all
    // supplied identifiers in addition to the required keys for each message.
    pub(crate) fn check(&self, item: &VerifiedInstrument) -> anyhow::Result<()> {
        let manifest = &item.manifest;
        let agrees = |value: &Option<String>, expected: Option<&str>| {
            value
                .as_deref()
                .is_none_or(|v| v.is_empty() || Some(v) == expected)
        };
        anyhow::ensure!(
            agrees(&self.instrument_uid, Some(&manifest.mapping.uid))
                && agrees(&self.position_uid, Some(&manifest.position_uid))
                && agrees(&self.instrument_type, Some(family_name(manifest.family)))
                && agrees(&self.ticker, Some(&manifest.ticker))
                && agrees(&self.class_code, Some(&manifest.class_code))
                && agrees(&self.figi, item.source["instrument"]["figi"].as_str()),
            "broker evidence conflicts with the verified listing"
        );
        Ok(())
    }
}

pub(crate) fn income_instrument<'a>(
    row: &Value,
    instruments: &HashMap<&str, &'a VerifiedInstrument>,
) -> anyhow::Result<Option<&'a VerifiedInstrument>> {
    OperationIdentity::deserialize(row)?.resolve_income(instruments)
}

impl OperationIdentity {
    fn resolve_income<'a>(
        &self,
        instruments: &HashMap<&str, &'a VerifiedInstrument>,
    ) -> anyhow::Result<Option<&'a VerifiedInstrument>> {
        let issue = self.income_instrument(instruments)?;
        let bond = matches!(
            self.kind.as_str(),
            "OPERATION_TYPE_COUPON"
                | "OPERATION_TYPE_BOND_REPAYMENT"
                | "OPERATION_TYPE_BOND_REPAYMENT_FULL"
        );
        let supplied = |s: &Option<String>| s.as_deref().is_some_and(|s| !s.is_empty());
        let Some(item) = issue else {
            anyhow::ensure!(
                !bond
                    && !supplied(&self.listing.figi)
                    && !supplied(&self.listing.ticker)
                    && !supplied(&self.listing.class_code),
                "income lacks a broker identity"
            );
            return Ok(None);
        };
        let manifest = &item.manifest;
        let allowed = if bond {
            manifest.family == InstrumentFamily::Bond
        } else {
            matches!(
                manifest.family,
                InstrumentFamily::Share | InstrumentFamily::Fund
            )
        };
        anyhow::ensure!(allowed, "invalid income instrument family");
        self.listing.check(item)?;
        Ok(Some(item))
    }

    // A supplied instrument UID is authoritative. Never fall back to a
    // position on a conflicting UID or select among multiple listings.
    fn income_instrument<'a>(
        &self,
        instruments: &HashMap<&str, &'a VerifiedInstrument>,
    ) -> anyhow::Result<Option<&'a VerifiedInstrument>> {
        let position = self
            .listing
            .position_uid
            .as_deref()
            .filter(|id| !id.is_empty());

        if let Some(uid) = self
            .listing
            .instrument_uid
            .as_deref()
            .filter(|id| !id.is_empty())
        {
            let issue = *instruments
                .get(uid)
                .context("unverified income instrument")?;
            return Ok(Some(issue));
        }
        let Some(position) = position else {
            return Ok(None);
        };
        let mut matches = instruments
            .values()
            .filter(|v| v.manifest.position_uid == position);
        let issue = *matches.next().context("unverified income position")?;
        anyhow::ensure!(matches.next().is_none(), "ambiguous income position");
        Ok(Some(issue))
    }
}

#[derive(Default)]
struct AccountHistory {
    trades: BTreeMap<InstrumentId, TradedListing>,
    income: Vec<OperationIdentity>,
}

impl AccountHistory {
    fn missing_uids(&self) -> anyhow::Result<Vec<&str>> {
        let mut known: HashSet<_> = self
            .trades
            .values()
            .map(|listing| listing.uid.as_str())
            .collect();
        let mut missing = Vec::new();

        for row in &self.income {
            if let Some(uid) = row
                .listing
                .instrument_uid
                .as_deref()
                .filter(|id| !id.is_empty())
                && known.insert(uid)
            {
                segment(uid)?;
                missing.push(uid);
            }
        }
        Ok(missing)
    }

    async fn income_listings(&self, client: &TBankClient) -> anyhow::Result<Vec<UidListing>> {
        let mut listings = Vec::new();
        for uid in self.missing_uids()? {
            listings.push(client.listing_by_uid(uid).await?);
        }
        listings.sort_by_key(|listing| listing.id);
        Ok(listings)
    }

    fn verify_income(&self, verified: &[VerifiedInstrument]) -> anyhow::Result<()> {
        let instruments = verified
            .iter()
            .map(|v| (v.manifest.mapping.uid.as_str(), v))
            .collect();

        for row in &self.income {
            row.resolve_income(&instruments)?;
        }
        Ok(())
    }
}

fn account_history(
    account: &str,
    opened: UnixNanos,
    until: UnixNanos,
    rows: Vec<Value>,
) -> anyhow::Result<AccountHistory> {
    let mut history = AccountHistory::default();
    let listings = &mut history.trades;
    let mut operations = HashSet::new();

    for row in rows {
        let op: OperationIdentity = serde_json::from_value(row)?;
        anyhow::ensure!(
            op.broker_account_id == account
                && op.state == "OPERATION_STATE_EXECUTED"
                && !op.id.is_empty()
                && operations.insert(op.id.clone())
                && (opened..=until).contains(&try_datetime_to_unix_nanos(op.date)?),
            "invalid operation identity or period during account discovery"
        );

        if matches!(
            op.kind.as_str(),
            "OPERATION_TYPE_COUPON"
                | "OPERATION_TYPE_BOND_REPAYMENT"
                | "OPERATION_TYPE_BOND_REPAYMENT_FULL"
                | "OPERATION_TYPE_DIVIDEND"
                | "OPERATION_TYPE_DIVIDEND_TAX"
        ) {
            history.income.push(op);
            continue;
        }

        if !matches!(
            op.kind.as_str(),
            "OPERATION_TYPE_BUY" | "OPERATION_TYPE_SELL"
        ) {
            continue;
        }
        let ticker = op.listing.ticker.context("missing historical ticker")?;
        let board = op.listing.class_code.context("missing historical board")?;
        let uid = op
            .listing
            .instrument_uid
            .context("missing historical instrument UID")?;
        let position = op
            .listing
            .position_uid
            .context("missing historical position UID")?;

        for field in [&ticker, &board, &uid, &position] {
            segment(field)?;
        }
        let id = format!("{ticker}-{board}.MOEX").parse::<InstrumentId>()?;
        let family = account_family(
            &op.listing
                .instrument_type
                .context("missing historical instrument family")?,
        )?;
        let item = TradedListing {
            family,
            uid,
            position,
            figi: op.listing.figi.filter(|s| !s.is_empty()),
        };

        if let Some(prior) = listings.get(&id) {
            anyhow::ensure!(*prior == item, "conflicting historical listing identities");
        } else {
            listings.insert(id, item);
        }
    }
    Ok(history)
}

fn extend_selection(
    requested: &[(InstrumentFamily, InstrumentId)],
    history: &BTreeMap<InstrumentId, TradedListing>,
) -> anyhow::Result<Vec<(InstrumentFamily, InstrumentId)>> {
    let mut selected = requested.to_vec();
    let families = requested
        .iter()
        .map(|(family, id)| (*id, *family))
        .collect::<HashMap<_, _>>();

    for (&id, listing) in history {
        if let Some(family) = families.get(&id) {
            anyhow::ensure!(
                *family == listing.family,
                "requested family conflicts with historical listing"
            );
        } else {
            selected.push((listing.family, id));
        }
    }
    Ok(selected)
}

impl TBankClient {
    /// Discover requested listings, trades and identified income since account opening,
    /// and current holdings. This resolves current definitions, not historical economics.
    ///
    /// # Errors
    /// Returns an error if pagination is incomplete, identity is ambiguous or inventory changes.
    pub async fn moex_account_history_instruments(
        &self,
        account: &str,
        requested: &[(InstrumentFamily, InstrumentId)],
        max_age_ns: u64,
        max_pages: usize,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        self.discover_account(account, requested, max_age_ns, Some(max_pages), None)
            .await
    }

    /// Discover account listings with current broker conversion estimates for
    /// foreign bond principal. Optional history includes traded and income listings.
    ///
    /// The inventory and FX budgets are independent and each at most 120 seconds.
    /// No account credentials or automatic refresh policy are retained.
    ///
    /// # Errors
    /// Returns an error if identity, history, inventory or current terms cannot be verified.
    pub async fn moex_account_instruments_with_broker_fx(
        &self,
        account: &str,
        requested: &[(InstrumentFamily, InstrumentId)],
        max_age_ns: u64,
        max_fx_age_ns: u64,
        history_max_pages: Option<usize>,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        self.discover_account(
            account,
            requested,
            max_age_ns,
            history_max_pages,
            Some(max_fx_age_ns),
        )
        .await
    }

    pub(super) async fn discover_account(
        &self,
        account: &str,
        requested: &[(InstrumentFamily, InstrumentId)],
        max_age_ns: u64,
        history_pages: Option<usize>,
        max_fx_age_ns: Option<u64>,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        anyhow::ensure!(
            history_pages.is_none_or(|pages| (1..=100).contains(&pages)),
            "invalid operation page budget"
        );
        anyhow::ensure!(
            max_fx_age_ns.is_none_or(|age| (1..=120_000_000_000).contains(&age)),
            "invalid bond FX age budget"
        );
        let id = self.scoped_account(account)?;
        let mut ids = HashSet::new();
        anyhow::ensure!(
            requested
                .iter()
                .all(|(_, id)| id.venue.as_str() == "MOEX" && ids.insert(*id)),
            "invalid or duplicate MOEX instrument"
        );
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid inventory observation budget"
        );
        tokio::time::timeout(Duration::from_nanos(max_age_ns), async {
            let raw = self.read_inventory(account).await?;
            let portfolio = Portfolio::deserialize(&raw.portfolio)?;
            let history = if let Some(max_pages) = history_pages {
                let access = self.account_access(account).await?;
                let opened = access.opened_at.context("missing account opening time")?;
                let until = now();
                let operations =
                    reconciliation::account_operations(self, account, opened, until, max_pages)
                        .await?;
                account_history(account, opened, until, operations)?
            } else {
                AccountHistory::default()
            };
            let mut selected = extend_selection(requested, &history.trades)?;
            let income = history.income_listings(self).await?;
            for listing in &income {
                if let Some((family, _)) = selected.iter().find(|(_, id)| *id == listing.id) {
                    anyhow::ensure!(*family == listing.family, "income listing family conflict");
                } else {
                    selected.push((listing.family, listing.id));
                }
            }
            let selection = inventory_selection(account, &portfolio, &selected)?;
            let universe = match max_fx_age_ns {
                Some(age) => {
                    self.moex_instruments_with_broker_fx(&selection, account, age)
                        .await?
                }
                None => self.moex_instruments(&selection).await?,
            };
            universe.check_position_scope()?;
            for (&id, listing) in &history.trades {
                listing.check(id, &universe)?;
            }

            for listing in income {
                listing.check(&universe)?;
            }
            let verified = universe.verify_all(self).await?;
            history.verify_income(&verified)?;

            for row in &portfolio.positions {
                if row.instrument_type == "currency" && row.ticker == "RUB000UTSTOM" {
                    continue;
                }
                let instrument = universe.id_by_uid(&row.instrument_uid)?;
                anyhow::ensure!(
                    universe.position_uid(instrument)? == row.position_uid
                        && instrument.symbol.as_str()
                            == format!("{}-{}", row.ticker, row.class_code),
                    "portfolio identity differs from broker listing"
                );
            }
            let before = decode(
                account,
                raw.positions,
                raw.portfolio,
                &verified,
                raw.windows,
            )?;
            let after = self.account_observation(account, &verified).await?;
            let as_of = now();
            before.verify_convergence(&after, as_of, max_age_ns, max_age_ns)?;
            universe.check_inventory_terms(&verified, as_of)?;
            after.security_position_reports(id, &verified, None)?;
            Ok(universe)
        })
        .await
        .context("account discovery timed out")?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{provider::tests::listing, tbank::Environment};

    #[tokio::test]
    async fn account_fx_discovery_validates_both_clocks_and_history_before_io() {
        let client =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();

        for (inventory, fx, pages, message) in [
            (0, 1, None, "invalid inventory observation budget"),
            (1, 0, None, "invalid bond FX age budget"),
            (1, 120_000_000_001, Some(1), "invalid bond FX age budget"),
            (1, 1, Some(0), "invalid operation page budget"),
            (1, 1, Some(101), "invalid operation page budget"),
        ] {
            let error = client
                .moex_account_instruments_with_broker_fx("account", &[], inventory, fx, pages)
                .await
                .unwrap_err();
            assert_eq!(error.to_string(), message);
        }
    }

    fn purchase() -> Value {
        json!({
            "id":"a","brokerAccountId":"account","state":"OPERATION_STATE_EXECUTED",
            "type":"OPERATION_TYPE_BUY","date":"1970-01-01T00:00:01Z",
            "instrumentType":"share","ticker":"SBER","classCode":"TQBR",
            "instrumentUid":"uid","positionUid":"position","figi":"FIGI"
        })
    }

    fn discover(rows: Vec<Value>) -> anyhow::Result<BTreeMap<InstrumentId, TradedListing>> {
        Ok(account_history("account", 1.into(), 2_000_000_000.into(), rows)?.trades)
    }

    #[rstest::rstest]
    fn income_discovery_deduplicates_issues_without_creating_trades() {
        let mut dividend = purchase();
        dividend["id"] = json!("gross");
        dividend["type"] = json!("OPERATION_TYPE_DIVIDEND");
        let mut tax = dividend.clone();
        tax["id"] = json!("tax");
        tax["type"] = json!("OPERATION_TYPE_DIVIDEND_TAX");
        let mut coupon = purchase();
        coupon["id"] = json!("coupon");
        coupon["type"] = json!("OPERATION_TYPE_COUPON");
        coupon["instrumentUid"] = json!("bond");
        coupon["positionUid"] = json!("bond-position");
        for key in ["instrumentType", "figi", "classCode", "ticker"] {
            coupon.as_object_mut().unwrap().remove(key);
        }
        let mut rows = vec![dividend, tax, coupon];
        let read = |rows| account_history("account", 1.into(), 2_000_000_000.into(), rows).unwrap();
        let income = read(rows.clone());
        assert_eq!(income.missing_uids().unwrap(), ["uid", "bond"]);
        assert!(income.trades.is_empty());
        let (mut share, _) = crate::orders::tests::fixture();
        share.manifest = crate::provider::tests::manifest();
        share.source = json!({"instrument":{"figi":"FIGI"}});
        let (mut bond, _) = crate::orders::tests::bond_fixture();
        bond.manifest.mapping.uid = "bond".into();
        bond.manifest.position_uid = "bond-position".into();
        assert!(income.verify_income(std::slice::from_ref(&share)).is_err());
        income.verify_income(&[share, bond]).unwrap();
        rows.push(purchase());
        let mixed = read(rows);
        assert_eq!(mixed.missing_uids().unwrap(), ["bond"]);
        assert_eq!(mixed.trades.len(), 1);
    }

    #[rstest::rstest]
    #[case("classCode", "TQTF")]
    #[case("ticker", "OTHER")]
    #[case("instrumentType", "bond")]
    #[case("figi", "OTHER")]
    #[case("instrumentUid", "other")]
    #[case("positionUid", "other")]
    #[case("type", "OPERATION_TYPE_COUPON")]
    fn income_requires_consistent_listing_evidence(#[case] field: &str, #[case] other: &str) {
        let (mut verified, _) = crate::orders::tests::fixture();
        verified.manifest = crate::provider::tests::manifest();
        verified.source = json!({"instrument":listing()});
        verified.source["instrument"]["figi"] = json!("FIGI");
        let items = [verified];
        let mut row = purchase();
        row["type"] = json!("OPERATION_TYPE_DIVIDEND");
        let check = |row| {
            account_history("account", 1.into(), 2_000_000_000.into(), vec![row])
                .unwrap()
                .verify_income(&items)
        };
        check(row.clone()).unwrap();
        row[field] = json!(other);
        assert!(check(row).is_err());
    }

    #[rstest::rstest]
    fn closed_listing_requires_current_uid_position_and_figi() {
        let mut sale = purchase();
        sale["id"] = json!("b");
        sale["type"] = json!("OPERATION_TYPE_SELL");
        let deposit = json!({"id":"c","brokerAccountId":"account","state":"OPERATION_STATE_EXECUTED",
            "type":"OPERATION_TYPE_INPUT","date":"1970-01-01T00:00:01Z"});
        let history = discover(vec![sale, deposit, purchase()]).unwrap();
        let id = InstrumentId::from("SBER-TQBR.MOEX");
        let share = (InstrumentFamily::Share, id);
        let future = (
            InstrumentFamily::Future,
            InstrumentId::from("SRH7-SPBFUT.MOEX"),
        );
        assert_eq!(
            extend_selection(&[future], &history).unwrap(),
            vec![future, share]
        );
        assert_eq!(
            extend_selection(&[share, future], &history).unwrap(),
            vec![share, future]
        );
        assert!(extend_selection(&[(InstrumentFamily::Bond, id)], &history).is_err());
        let provider = |row| {
            TBankInstrumentUniverse::from_listings(&[(InstrumentFamily::Share, row)], 100.into())
                .unwrap()
        };
        let mut row = listing();
        row["figi"] = json!("FIGI");
        history[&id].check(id, &provider(row.clone())).unwrap();

        for key in ["uid", "positionUid", "figi"] {
            let mut changed = row.clone();
            changed[key] = json!("other");
            assert!(history[&id].check(id, &provider(changed)).is_err());
        }
    }

    #[rstest::rstest]
    #[case("brokerAccountId", "other")]
    #[case("date", "1970-01-01T00:00:03Z")]
    #[case("state", "OPERATION_STATE_CANCELED")]
    #[case("classCode", "")]
    #[case("ticker", "../other")]
    #[case("instrumentType", "unsupported")]
    #[case("instrumentUid", "other")]
    #[case("positionUid", "other")]
    #[case("figi", "other")]
    #[case("instrumentType", "bond")]
    #[case("id", "a")]
    fn history_rejects_conflicting_or_unscoped_trades(#[case] field: &str, #[case] value: &str) {
        let mut second = purchase();
        second["id"] = json!("b");
        second[field] = json!(value);
        assert!(discover(vec![purchase(), second]).is_err());
    }
}

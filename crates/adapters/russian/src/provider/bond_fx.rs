//! Read-only bond conversion observations from the broker's limit price estimator.

use anyhow::Context;
use nautilus_core::{DurationNanos, UnixNanos, time::get_atomic_clock_realtime};
use nautilus_model::{
    financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention},
    identifiers::InstrumentId,
    types::Currency,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};

use super::{InstrumentFamily, TBankInstrumentUniverse, WireInstrument};
use crate::{
    catalog::CatalogIdentity,
    common::segment,
    live_instruments,
    tbank::{Environment, Quotation, TBankClient, evidence_digest, integer},
};

pub(super) fn ticker_and_board(id: &InstrumentId) -> anyhow::Result<(&str, &str)> {
    let (ticker, board) = id
        .symbol
        .as_str()
        .rsplit_once('-')
        .context("board-qualified bond required")?;
    segment(ticker)?;
    segment(board)?;
    Ok((ticker, board))
}

fn checked_listing(id: &InstrumentId, mut source: Value) -> anyhow::Result<Value> {
    let (ticker, board) = ticker_and_board(id)?;
    let row = source
        .get_mut("instrument")
        .context("missing bond listing")?
        .take();
    let identity: CatalogIdentity = serde_json::from_value(row.clone())?;
    anyhow::ensure!(
        identity.ticker == ticker
            && identity.class_code == board
            && identity.instrument_id()? == *id,
        "bond lookup identity mismatch"
    );
    InstrumentFamily::Bond.validate_listing(&row)?;
    Ok(row)
}

impl TBankClient {
    pub(super) async fn bond_listing(&self, id: &InstrumentId) -> anyhow::Result<Value> {
        let (ticker, board) = ticker_and_board(id)?;
        let source = self
            .post(
                "InstrumentsService",
                "BondBy",
                json!({"idType":"INSTRUMENT_ID_TYPE_TICKER", "id":ticker, "classCode":board}),
            )
            .await?;
        checked_listing(id, source)
    }

    /// Discover a mixed data selection using per-instrument broker FX observations.
    /// The caller sets the maximum age of the entire read, up to 120 seconds.
    /// No order is submitted. The estimate does not establish a future settlement rate.
    ///
    /// # Errors
    /// Returns an error if the selection, account, freshness or preview evidence is invalid.
    pub async fn moex_instruments_with_broker_fx(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        segment(account)?;
        anyhow::ensure!(
            (1..=120_000_000_000).contains(&max_age_ns),
            "invalid bond FX age budget"
        );
        tokio::time::timeout(
            std::time::Duration::from_nanos(max_age_ns),
            self.discover_bond_fx(selections, account, max_age_ns),
        )
        .await
        .context("bond FX selection expired")?
    }

    async fn discover_bond_fx(
        &self,
        selections: &[(InstrumentFamily, InstrumentId)],
        account: &str,
        max_age_ns: u64,
    ) -> anyhow::Result<TBankInstrumentUniverse> {
        let clock = get_atomic_clock_realtime();
        let start = clock.get_time_ns();
        let end = start
            .checked_add(DurationNanos::new(max_age_ns))
            .context("bond FX clock overflow")?;
        let rows = self.moex_listings(selections, true).await?;
        let environment = self.environment();
        let (service, method) = match environment {
            Environment::Sandbox => ("SandboxService", "GetSandboxOrderPrice"),
            Environment::Production => ("OrdersService", "GetOrderPrice"),
        };
        let mut terms = Vec::new();

        for ((family, id), (_, row)) in selections.iter().zip(&rows) {
            if *family != InstrumentFamily::Bond {
                continue;
            }
            let reference: WireInstrument = serde_json::from_value(row.clone())?;
            let nominal = reference.nominal.as_ref().context("missing bond nominal")?;

            if nominal.currency.eq_ignore_ascii_case(&reference.currency) {
                continue;
            }
            anyhow::ensure!(
                reference.currency.eq_ignore_ascii_case("rub") && reference.lot > 0,
                "broker FX requires RUB bond settlement"
            );
            segment(&reference.uid)?;
            anyhow::ensure!(clock.get_time_ns() < end, "bond FX selection expired");
            // A fixed cash price requests one lot's conversion metadata. Neither
            // this price nor the estimate's accrued amount is a market quote.
            let preview = self
                .post(
                    service,
                    method,
                    json!({
                        "accountId": account, "instrumentId": reference.uid,
                        "quantity": "1", "direction": "ORDER_DIRECTION_BUY",
                        "price": {"units":"100","nano":0}
                    }),
                )
                .await?;
            let observed = clock.get_time_ns();
            anyhow::ensure!(
                start <= observed && observed < end,
                "stale bond FX observation"
            );
            terms.push(observation(
                *id,
                row,
                &reference,
                &preview,
                environment,
                observed,
                end,
            )?);
        }
        let now = clock.get_time_ns();
        anyhow::ensure!(start <= now && now < end, "bond FX selection expired");
        let has_fx = !terms.is_empty();
        let mut universe =
            TBankInstrumentUniverse::from_listings_with_bond_terms(&rows, now, terms)?;
        universe.broker_fx_environment = has_fx.then_some(environment);
        Ok(universe)
    }
}

fn observation(
    instrument: InstrumentId,
    row: &Value,
    reference: &WireInstrument,
    preview: &Value,
    environment: Environment,
    observed: UnixNanos,
    end: UnixNanos,
) -> anyhow::Result<DatedTerms> {
    let currency = Currency::RUB();
    let lot_size = Decimal::from(reference.lot);
    let nominal = reference.nominal.as_ref().context("missing bond nominal")?;
    let conversion: Quotation =
        serde_json::from_value(preview["extraBond"]["nominalConversionRate"].clone())?;
    let rate = conversion.decimal()?;
    anyhow::ensure!(
        integer(&preview["lotsRequested"])? == 1
            && live_instruments::money(&preview["initialOrderAmount"], currency)?
                == Decimal::from(100) * lot_size
            && rate > Decimal::ZERO,
        "invalid broker bond FX preview"
    );
    let digest = evidence_digest(&serde_json::to_vec(&(environment, row, preview))?);
    Ok(DatedTerms {
        id: format!("bond-fx-{observed}-{digest}"),
        instrument,
        effective_from: observed,
        effective_to: Some(end),
        available_at: observed,
        source_sha256: digest,
        supersedes: None,
        money: MoneyTerms {
            currency,
            lot_size,
            quantity_increment: Decimal::ONE,
            price_increment: reference.min_price_increment.decimal()?.normalize(),
            margin: MarginRates::default(),
            quotation: QuoteConvention::CleanPercent {
                nominal: nominal.value.decimal()?,
                nominal_currency: nominal.currency.to_ascii_uppercase().parse()?,
                nominal_fx: Some(rate),
            },
        },
    })
}

impl TBankInstrumentUniverse {
    /// Returns the selected bond publications in deterministic archive order.
    #[must_use]
    pub fn bond_terms(&self) -> Vec<DatedTerms> {
        self.book
            .ordered_versions()
            .into_iter()
            .filter(|terms| {
                self.positions
                    .get(&terms.instrument)
                    .is_some_and(|&index| self.manifests[index].family == InstrumentFamily::Bond)
            })
            .collect()
    }

    pub(super) fn check_fx_environment(&self, client: &TBankClient) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.broker_fx_environment
                .is_none_or(|env| env == client.environment()),
            "broker FX environment mismatch"
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::financial::QuantityUnit;

    use super::*;
    use crate::provider::{BondAccrualSnapshot, TBankInstrumentProvider, tests::listing};

    fn bond() -> Value {
        let mut row = listing();
        row.as_object_mut().unwrap().remove("shareType");
        row["bondType"] = json!("BOND_TYPE_UNSPECIFIED");
        row["nominal"] = json!({"currency":"usd","units":"100"});
        row["lot"] = json!(100);
        row["placementDate"] = json!("1970-01-01T00:00:00.000000001Z");
        row["maturityDate"] = json!("1971-01-01T00:00:00Z");
        row
    }

    fn preview() -> Value {
        json!({
            "lotsRequested":"1",
            "initialOrderAmount":{"currency":"rub","units":"10000"},
            "extraBond":{
                "aciValue":{"currency":"rub","units":"251"},
                "nominalConversionRate":{"units":"82","nano":793_700_000}
            }
        })
    }

    fn decode(row: &Value, response: &Value, env: Environment) -> anyhow::Result<DatedTerms> {
        observation(
            InstrumentId::from("SBER-TQBR.MOEX"),
            row,
            &serde_json::from_value(row.clone())?,
            response,
            env,
            10_u64.into(),
            20_u64.into(),
        )
    }

    #[rstest::rstest]
    fn calendar_requires_exact_per_security_accrual_in_settlement_currency() {
        let mut row = bond();
        row["aciValue"] = json!({"currency":"usd","units":"2","nano":510_000_000});
        let fx = decode(&row, &preview(), Environment::Sandbox).unwrap();
        let id = fx.instrument;
        let mut universe = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &[(InstrumentFamily::Bond, row.clone())],
            11_u64.into(),
            vec![fx],
        )
        .unwrap();
        universe.broker_fx_environment = Some(Environment::Sandbox);
        let source = json!({
            "environment":"Sandbox", "uid":row["uid"],
            "started_at":11,"reference_at":12,"available_at":13,
            "reference":{"instrument":row},
            "calendar":{"accruedInterests":[{
                "date":"1970-01-01T00:00:00Z",
                "nominal":{"units":"100"},
                "value":{"units":"207","nano":812_187_000}
            }]}
        });
        let mark = |data: Value| {
            let snapshot: BondAccrualSnapshot = serde_json::from_value(data).unwrap();
            universe.bond_mark(id, &snapshot, Decimal::from(100))
        };
        let (bond, quote) = mark(source.clone()).unwrap();
        let result = bond
            .consideration(&universe.book, &quote, Decimal::ONE, QuantityUnit::Lots)
            .unwrap();
        assert_eq!(result.dirty().unwrap().amount_nanos, 848_718_218_700_000);

        for (path, replacement) in [
            ("/environment", json!("Production")),
            ("/reference/instrument/aciValue/currency", json!("rub")),
            ("/calendar/accruedInterests/0/nominal/units", json!("1000")),
            (
                "/calendar/accruedInterests/0/value/nano",
                json!(810_000_000),
            ),
            (
                "/calendar/accruedInterests/0/date",
                json!("1970-01-02T00:00:00Z"),
            ),
            ("/calendar/accruedInterests", json!([{}, {}])),
        ] {
            let mut changed = source.clone();
            *changed.pointer_mut(path).unwrap() = replacement;
            assert!(mark(changed).is_err(), "{path}");
        }
    }

    #[rstest::rstest]
    fn direct_lookup_binds_ticker_board_and_exchange() {
        let mut row = bond();
        row["ticker"] = json!("TEST-1");
        let id = InstrumentId::from("TEST-1-TQBR.MOEX");
        assert_eq!(ticker_and_board(&id).unwrap(), ("TEST-1", "TQBR"));
        assert_eq!(
            checked_listing(&id, json!({"instrument":row})).unwrap(),
            row
        );
        assert!(ticker_and_board(&InstrumentId::from("TEST.MOEX")).is_err());
        assert!(checked_listing(&id, json!({})).is_err());

        for field in ["ticker", "classCode", "realExchange"] {
            let mut changed = row.clone();
            changed[field] = json!("OTHER");
            assert!(checked_listing(&id, json!({"instrument":changed})).is_err());
        }
    }

    #[tokio::test]
    async fn preview_binds_the_rate_to_the_listing_clock_and_environment() {
        let row = bond();
        let data = preview();
        let fx = decode(&row, &data, Environment::Sandbox).unwrap();
        assert_ne!(
            fx.source_sha256,
            decode(&row, &data, Environment::Production)
                .unwrap()
                .source_sha256
        );
        assert_eq!(fx.available_at, UnixNanos::from(10_u64));
        let clean = fx
            .money
            .consideration(Decimal::from(100), Decimal::ONE, QuantityUnit::Lots)
            .unwrap();
        assert_eq!(clean.amount_nanos, 827_937_000_000_000);
        let id = fx.instrument;
        let mut universe = TBankInstrumentUniverse::from_listings_with_bond_terms(
            &[(InstrumentFamily::Bond, row.clone())],
            11_u64.into(),
            vec![fx.clone()],
        )
        .unwrap();
        universe.broker_fx_environment = Some(Environment::Sandbox);
        assert!(universe.historical_terms().is_none());
        assert_eq!(universe.bond_terms(), vec![fx]);
        let source = json!({"instrument":row});
        universe
            .load_reference(id, source.clone(), 19_u64.into())
            .unwrap();
        assert!(universe.load_reference(id, source, 20_u64.into()).is_err());
        let client =
            TBankClient::new(Environment::Production, "test-token".to_owned().into(), 1).unwrap();
        assert!(
            universe
                .verify_all(&client)
                .await
                .unwrap_err()
                .to_string()
                .contains("environment mismatch")
        );
        let mut provider = TBankInstrumentProvider::new(client, universe);
        assert!(
            provider
                .refresh(None)
                .await
                .unwrap_err()
                .to_string()
                .contains("environment mismatch")
        );
    }

    #[rstest::rstest]
    fn rejects_missing_or_inconsistent_price_estimates() {
        let row = bond();

        for rate in [
            Value::Null,
            json!({}),
            json!({"units":"-1"}),
            json!({"units":"1","nano":-5}),
            json!({"nano":1_000_000_000}),
        ] {
            let mut response = preview();
            response["extraBond"]["nominalConversionRate"] = rate;
            assert!(decode(&row, &response, Environment::Sandbox).is_err());
        }

        for (field, invalid) in [
            ("lotsRequested", json!("2")),
            (
                "initialOrderAmount",
                json!({"currency":"usd","units":"10000"}),
            ),
            (
                "initialOrderAmount",
                json!({"currency":"rub","units":"100"}),
            ),
        ] {
            let mut response = preview();
            response[field] = invalid;
            assert!(decode(&row, &response, Environment::Sandbox).is_err());
        }
    }

    #[tokio::test]
    async fn rejects_invalid_observation_requests_before_catalog_access() {
        let client =
            TBankClient::new(Environment::Sandbox, "test-token".to_owned().into(), 1).unwrap();
        let selection = [(InstrumentFamily::Bond, InstrumentId::from("TEST-TQCB.MOEX"))];

        for (account, age) in [("", 1), ("account", 0), ("account", 120_000_000_001)] {
            let err = client
                .moex_instruments_with_broker_fx(&selection, account, age)
                .await
                .unwrap_err();
            assert!(err.to_string().starts_with("invalid "));
        }
    }
}

//! Request ISS derivative observations through the native custom data path.

use jiff::civil::Date;
use nautilus_model::data::{CustomData, CustomDataTrait, DataType};

use super::*;
use crate::moex::{
    MoexContractSnapshot, MoexFuturesDescription, MoexFuturesSettlement, MoexIndicativeRate,
    MoexOptionDescription, MoexOptionSettlement,
};

fn dates(request: &RequestCustomData) -> anyhow::Result<(Date, Date)> {
    request
        .trade_date_range()?
        .context("missing settlement dates")
}

fn selection(
    selections: &HashMap<BarType, Selection>,
    kind: &DataType,
) -> anyhow::Result<Security> {
    let id = kind.identifier().context("missing derivative identifier")?;
    let snapshot = kind.type_name() == MoexContractSnapshot::type_name_static();
    let (market, board, suffix) = if kind.type_name() == MoexFuturesDescription::type_name_static()
        || kind.type_name() == MoexFuturesSettlement::type_name_static()
        || (snapshot && id.ends_with("-SPBFUT.MOEX"))
    {
        ("forts", "RFUD", "SPBFUT")
    } else if kind.type_name() == MoexOptionDescription::type_name_static()
        || kind.type_name() == MoexOptionSettlement::type_name_static()
        || (snapshot && id.ends_with("-SPBOPT.MOEX"))
    {
        ("options", "ROPD", "SPBOPT")
    } else {
        anyhow::bail!("unsupported ISS daily observation");
    };
    anyhow::ensure!(
        kind.metadata().is_none_or(Params::is_empty),
        "unexpected settlement metadata"
    );
    let mut selected = None;

    for (bar_type, source) in selections {
        if bar_type.instrument_id().to_string() != id {
            continue;
        }
        let Selection::Moex(_, security) = source else {
            anyhow::bail!("expected ISS mapping");
        };
        anyhow::ensure!(
            security.engine == "futures"
                && security.market == market
                && security.board == board
                && format!("{}-{suffix}.MOEX", security.secid) == id,
            "inconsistent ISS derivative selection"
        );
        selected = Some(security.clone());
    }
    selected.context("unconfigured ISS derivative")
}

async fn read(
    client: &MoexIssClient,
    security: Option<&Security>,
    kind: &DataType,
    range: Option<(Date, Date)>,
    policy: Option<&HistoricalCachePolicy>,
    card: Option<&MoexFuturesDescription>,
    option: Option<&MoexOptionDescription>,
) -> anyhow::Result<Vec<CustomData>> {
    let Some(security) = security else {
        let (from, to) = range.context("missing indicative dates")?;
        let base = kind.identifier().context("missing base currency")?;
        let rows = match policy {
            #[cfg(unix)]
            Some(policy) => {
                client
                    .cached_indicative_rates(&policy.cache, base, from, to, policy.offline)
                    .await?
            }
            #[cfg(not(unix))]
            Some(_) => anyhow::bail!("ISS indicative cache requires Unix"),
            None => client.indicative_rates(base, from, to).await?,
        };
        return Ok(rows
            .into_iter()
            .map(|row| CustomData::new(Arc::new(row), kind.clone()))
            .collect());
    };
    let Some((from, to)) = range else {
        anyhow::ensure!(
            !policy.is_some_and(|p| p.offline),
            "offline ISS client cannot fetch current contracts"
        );

        if kind.type_name() == MoexOptionDescription::type_name_static() {
            let row = client.option_description(&security.secid).await?;
            if let Some(option) = option {
                option.check_refresh(&row)?;
            }
            return Ok(vec![CustomData::new(Arc::new(row), kind.clone())]);
        }

        if kind.type_name() == MoexFuturesDescription::type_name_static() {
            let row = client.futures_description(&security.secid).await?;

            if let Some(card) = card {
                anyhow::ensure!(
                    row.instrument_id == card.instrument_id
                        && row.first_trade_date == card.first_trade_date
                        && row.last_trade_date == card.last_trade_date
                        && row.last_delivery_date == card.last_delivery_date,
                    "RFUD description changed contract"
                );
            }
            return Ok(vec![CustomData::new(Arc::new(row), kind.clone())]);
        }
        let row = client
            .contract_snapshot(&security.board, &security.secid)
            .await?;

        if let Some(card) = card {
            anyhow::ensure!(
                row.instrument_id == card.instrument_id
                    && row.last_trade_date == card.last_trade_date
                    && row.last_delivery_date == card.last_delivery_date,
                "RFUD snapshot changed contract"
            );
        }

        if let Some(option) = option {
            anyhow::ensure!(
                row.instrument_id == option.instrument_id
                    && row.last_trade_date == option.last_trade_date
                    && row.last_delivery_date == option.last_delivery_date
                    && row.strike == Some(option.strike)
                    && row.option_type.as_ref() == Some(&option.option_type)
                    && row.underlying_asset.as_ref() == Some(&option.underlying_asset)
                    && row.ts_init >= option.ts_init,
                "ROPD snapshot changed contract"
            );
        }
        return Ok(vec![CustomData::new(Arc::new(row), kind.clone())]);
    };
    let archive: Option<(String, Vec<u8>)> = match policy {
        #[cfg(unix)]
        Some(policy) => Some(
            client
                .cached_derivative_archive(&policy.cache, security, from, to, policy.offline)
                .await?,
        ),
        #[cfg(not(unix))]
        Some(_) => anyhow::bail!("ISS daily cache requires Unix"),
        None => None,
    };
    let secid = &security.secid;

    if security.board == "RFUD" {
        let history = match archive {
            Some((hash, bytes)) => {
                crate::moex::IssFuturesHistory::from_archive(&bytes, &hash, secid, from, to)?
            }
            None => client.futures_history(secid, from, to).await?,
        };
        anyhow::ensure!(
            history.received_at <= get_atomic_clock_realtime().get_time_ns(),
            "future ISS futures observation"
        );
        let rows = match card {
            Some(card) => {
                history.observations_for(card, get_atomic_clock_realtime().get_time_ns())?
            }
            None => history.observations()?,
        };
        Ok(rows
            .into_iter()
            .map(|row| CustomData::new(Arc::new(row), kind.clone()))
            .collect())
    } else {
        let history = match archive {
            Some((hash, bytes)) => {
                crate::moex::IssOptionHistory::from_archive(&bytes, &hash, secid, from, to)?
            }
            None => client.option_history(secid, from, to).await?,
        };
        anyhow::ensure!(
            history.received_at <= get_atomic_clock_realtime().get_time_ns(),
            "future ISS option observation"
        );
        let rows = match option {
            Some(card) => {
                history.observations_for(card, get_atomic_clock_realtime().get_time_ns())?
            }
            None => history.observations()?,
        };
        Ok(rows
            .into_iter()
            .map(|row| CustomData::new(Arc::new(row), kind.clone()))
            .collect())
    }
}

impl RussianHistoryDataClient {
    pub(super) fn request_settlements(&self, request: RequestCustomData) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.connected && request.client_id == self.id,
            "daily observations require the configured ISS client"
        );
        let policy = self.history_cache.clone();
        let Provider::Moex(client, _) = &self.provider else {
            anyhow::bail!("daily observations require ISS");
        };
        let security = if request.data_type.type_name() == MoexIndicativeRate::type_name_static() {
            None
        } else {
            Some(selection(&self.selections, &request.data_type)?)
        };
        let snapshot = request.data_type.type_name() == MoexContractSnapshot::type_name_static()
            || request.data_type.type_name() == MoexFuturesDescription::type_name_static()
            || request.data_type.type_name() == MoexOptionDescription::type_name_static();
        anyhow::ensure!(
            snapshot == request.current_snapshot()?,
            "expected current_snapshot only for contract snapshots"
        );
        let range = if snapshot {
            None
        } else {
            Some(dates(&request)?)
        };
        let mut card = None;
        let mut option = None;

        if let Some(security) = &security {
            let id = request
                .data_type
                .identifier()
                .context("missing derivative identifier")?
                .parse::<InstrumentId>()?;
            let now = get_atomic_clock_realtime().get_time_ns();

            if security.board == "RFUD" && !self.futures.is_empty() {
                let issue = self.futures.get(&id).context("missing RFUD contract")?;
                if let Some((from, till)) = range {
                    issue.check_dates(from, till, now)?;
                }
                card = Some(issue.clone());
            } else if security.board == "ROPD" && !self.options.is_empty() {
                let issue = self.options.get(&id).context("missing ROPD contract")?;
                if let Some((from, till)) = range {
                    issue.check_dates(from, till, now)?;
                }
                option = Some(issue.clone());
            }
        }
        let client = client.clone();
        let cancel = self.tasks.cancellation_token();
        self.spawn_request(request.request_id, None, |sender| async move {
            let result = tokio::select! {
                biased;
                () = cancel.cancelled() => return,
                result = read(&client, security.as_ref(), &request.data_type, range, policy.as_ref(), card.as_ref(), option.as_ref()) => result,
            };

            if cancel.is_cancelled() {
                return;
            }

            let event = match result {
                Ok(rows) => completed_history(DataResponse::Data(CustomDataResponse::new(
                    request.request_id,
                    request.client_id,
                    Some(Venue::from("MOEX")),
                    request.data_type,
                    rows,
                    None,
                    None,
                    get_atomic_clock_realtime().get_time_ns(),
                    request.params,
                ))),
                Err(_) => DataEvent::RequestFailed(DataRequestFailed {
                    request_id: request.request_id,
                    reason: "ISS derivative request failed".to_owned(),
                    response: None,
                }),
            };
            let _ = sender.send(event);
        })
    }
}

#[cfg(test)]
mod tests {
    use rstest::rstest;
    use rust_decimal::Decimal;
    use serde_json::json;

    use super::*;

    #[rstest]
    fn settlement_requests_bind_the_mapping_and_board() {
        let bar_type = "USDRUBF-SPBFUT.MOEX-1-HOUR-LAST-EXTERNAL".parse().unwrap();
        let mapping = BarMapping {
            bar_type,
            price_precision: 4,
            size_precision: 0,
            volume_multiplier: Decimal::ONE,
        };
        let mut security = Security {
            engine: "futures".to_owned(),
            market: "forts".to_owned(),
            board: "RFUD".to_owned(),
            secid: "USDRUBF".to_owned(),
        };
        let kind = DataType::new(
            "MoexFuturesSettlement",
            None,
            Some("USDRUBF-SPBFUT.MOEX".to_owned()),
        );
        let select = |listing| {
            selection(
                &HashMap::from([(bar_type, Selection::Moex(mapping, listing))]),
                &kind,
            )
        };
        assert_eq!(select(security.clone()).unwrap().secid, "USDRUBF");
        security.board = "ROPD".to_owned();
        assert!(select(security.clone()).is_err());
        security.board = "RFUD".to_owned();
        security.secid = "EURRUBF".to_owned();
        assert!(select(security).is_err());
        assert!(selection(&HashMap::new(), &kind).is_err());
    }

    #[rstest]
    fn settlement_dates_reject_conflicting_ranges_and_writeback() {
        let mut request = RequestCustomData {
            client_id: ClientId::from("MOEX_ISS"),
            data_type: DataType::new(
                "MoexOptionSettlement",
                None,
                Some("SR280CA7-SPBOPT.MOEX".to_owned()),
            ),
            start: None,
            end: None,
            limit: None,
            request_id: UUID4::new(),
            ts_init: 1.into(),
            params: Some(
                serde_json::from_value(json!({
                    "trade_date_from":"2026-12-01",
                    "trade_date_to":"2026-12-30"
                }))
                .unwrap(),
            ),
        };
        assert_eq!(dates(&request).unwrap().1.to_string(), "2026-12-30");
        request.start = Some(Timestamp::from_second(60).unwrap());
        assert!(dates(&request).is_err());
        request.start = None;
        request.params = Some(
            serde_json::from_value(json!({
                "trade_date_from":"2026-12-01",
                "trade_date_to":"2026-12-30",
                "update_catalog":true
            }))
            .unwrap(),
        );
        assert!(dates(&request).is_err());
    }
}

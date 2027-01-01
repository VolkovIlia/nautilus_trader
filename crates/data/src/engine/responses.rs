// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2027 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
//  You may not use this file except in compliance with the License.
//  You may obtain a copy of the License at https://www.gnu.org/licenses/lgpl-3.0.en.html
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.
// -------------------------------------------------------------------------------------------------

use std::sync::Arc;

use indexmap::IndexMap;
use nautilus_common::messages::data::InstrumentsResponse;
use nautilus_core::Params;
use nautilus_model::data::{BatchView, DataRef};

use super::{
    BookDeltasResponse, BookType, Cache, CustomData, CustomDataResponse, Data, DataEngine,
    DataResponse, DataResponseEnvelope, Display, FromStr, HasTsInit, InstrumentAny, InstrumentId,
    NANOSECONDS_IN_DAY, OrderBook, OrderBookDeltas, RecordFlag, RequestCommand, UUID4, UnixNanos,
    requests::request_dates, type_name,
};
use crate::contract::ContractWindow;

const PARAM_DATA_COUNT: &str = "data_count";

impl DataEngine {
    // Replays a day-start snapshot forward to the request's original start: when the first delta
    // is an F_SNAPSHOT on a UTC day boundary, rebuilds the book from the deltas before the start
    // and replaces them with one snapshot keyed at the start, then forwards the rest unchanged.
    pub(super) fn book_deltas_snapshot_replay(
        &self,
        resp: &mut BookDeltasResponse,
    ) -> anyhow::Result<()> {
        let Some(original_start_ns) = resp.start else {
            return Ok(());
        };

        let Some(first) = resp.data.first().copied() else {
            return Ok(());
        };

        if !RecordFlag::F_SNAPSHOT.matches(first.flags) {
            return Ok(());
        }

        if first.ts_init.as_u64() % NANOSECONDS_IN_DAY != 0 {
            return Ok(());
        }

        // Nothing to fast-forward when the request starts at or before the day-start snapshot
        if original_start_ns <= first.ts_init {
            return Ok(());
        }

        if self
            .cache
            .borrow()
            .instrument(&resp.instrument_id)
            .is_none()
        {
            log::warn!(
                "Instrument {} not found in cache, skipping snapshot replay",
                resp.instrument_id,
            );
            return Ok(());
        }

        let book_type = resp
            .params
            .as_ref()
            .and_then(|p| p.get_str("book_type"))
            .and_then(|s| BookType::from_str(s).ok())
            .unwrap_or(BookType::L2_MBP);

        let split = resp
            .data
            .iter()
            .position(|delta| delta.ts_init >= original_start_ns)
            .unwrap_or(resp.data.len());
        let (before, after) = resp.data.split_at(split);

        let mut book = OrderBook::new(resp.instrument_id, book_type);
        let batch = OrderBookDeltas::new(resp.instrument_id, before.to_vec());
        if let Err(e) = book.apply_deltas(&batch) {
            anyhow::bail!(
                "Failed to rebuild order book {} for snapshot replay: {e}",
                resp.instrument_id,
            );
        }

        let mut new_data = book.to_deltas(original_start_ns, original_start_ns).deltas;
        new_data.extend_from_slice(after);
        resp.data = new_data.into();

        Ok(())
    }
}

// Keeps an earlier failure reason when a completed envelope fails again
pub(super) fn append_failure(
    envelope: DataResponseEnvelope,
    reason: String,
) -> DataResponseEnvelope {
    let reason = match envelope.failure_reason() {
        Some(existing) => format!("{existing}; {reason}"),
        None => reason,
    };

    envelope.with_failure(reason)
}

#[inline(always)]
pub(super) fn log_if_empty_response<T, I: Display>(
    data: &[T],
    id: &I,
    correlation_id: &UUID4,
) -> bool {
    if data.is_empty() {
        let name = type_name::<T>();
        let short_name = name.rsplit("::").next().unwrap_or(name);
        log::warn!("Received empty {short_name} response for {id} {correlation_id}");
        return true;
    }

    false
}

pub(super) fn response_data_count(resp: &DataResponse) -> u64 {
    resp.params()
        .and_then(|params| params.get_u64(PARAM_DATA_COUNT))
        .or_else(|| resp.record_count().map(|count| count as u64))
        .unwrap_or(0)
}

pub(super) fn parent_response_params(params: Option<&Params>, data_count: u64) -> Params {
    let mut params = params.map_or_default(|params| IndexMap::clone(params));
    if data_count != 0 {
        params.insert(PARAM_DATA_COUNT.to_string(), serde_json::json!(data_count));
    }

    Params::new(params)
}

// A book-delta batch carries one instrument ID, so different instruments must stay separate
pub(super) fn rebuild_pipeline_response(
    parent_id: UUID4,
    parent: Option<&RequestCommand>,
    legs: Vec<DataResponse>,
) -> Option<DataResponse> {
    let (start, end) = parent_request_window(parent);
    let mut iter = legs.into_iter();
    let first = iter.next()?;

    let response = match first {
        DataResponse::Data(mut acc) => {
            let mut data = custom_response_data(&acc, parent_id)?;

            for leg in iter {
                let DataResponse::Data(other) = leg else {
                    return None;
                };

                data.extend(custom_response_data(&other, parent_id)?);
            }

            data.sort_by_key(CustomData::ts_init);
            acc.data = Arc::new(data);
            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::Data(acc)
        }
        DataResponse::Instrument(acc) => {
            let data = merge_instrument_data(vec![acc.data], iter)?;
            DataResponse::Instruments(InstrumentsResponse::new(
                parent_id,
                acc.client_id,
                acc.instrument_id.venue,
                data,
                start.or(acc.start),
                end.or(acc.end),
                acc.ts_init,
                acc.params,
            ))
        }
        DataResponse::Instruments(mut acc) => {
            acc.data = merge_instrument_data(acc.data, iter)?;
            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::Instruments(acc)
        }
        DataResponse::Quotes(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::Quotes(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| (row.ts_init, row.instrument_id),
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            if let Some(RequestCommand::Quotes(parent)) = parent {
                acc.instrument_ids.clone_from(&parent.instrument_ids);
            }

            DataResponse::Quotes(acc)
        }
        DataResponse::Trades(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::Trades(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| (row.ts_init, row.instrument_id),
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            if let Some(RequestCommand::Trades(parent)) = parent {
                acc.instrument_ids.clone_from(&parent.instrument_ids);
            }

            DataResponse::Trades(acc)
        }
        DataResponse::FundingRates(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::FundingRates(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::FundingRates(acc)
        }
        DataResponse::Bars(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::Bars(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::Bars(acc)
        }
        DataResponse::BookDeltas(mut acc) => {
            let instrument_id = acc.instrument_id;
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::BookDeltas(r) = r else {
                        return None;
                    };

                    same_instrument(r.instrument_id, instrument_id).then_some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::BookDeltas(acc)
        }
        DataResponse::BookDepth(mut acc) => {
            acc.data = merge_series(
                acc.data,
                iter.map(|r| {
                    let DataResponse::BookDepth(r) = r else {
                        return None;
                    };

                    Some(r.data)
                }),
                |row| row.ts_init,
            )?;

            acc.start = start.or(acc.start);
            acc.end = end.or(acc.end);
            DataResponse::BookDepth(acc)
        }
        _ => return None,
    };

    Some(rebind_response_correlation(response, parent_id))
}

pub(super) fn same_instrument(left: InstrumentId, right: InstrumentId) -> bool {
    left == right
        || (left.symbol.as_str() == right.symbol.as_str()
            && left.venue.as_str() == right.venue.as_str())
}

fn merge_series<T: Clone, K: Ord>(
    mut data: BatchView<T>,
    legs: impl Iterator<Item = Option<BatchView<T>>>,
    key: impl Fn(&T) -> K,
) -> Option<BatchView<T>> {
    let mut batches = Vec::new();

    for leg in legs {
        let leg = leg?;

        if leg.is_empty() {
            continue;
        }

        if data.is_empty() {
            data = leg;
        } else {
            batches.push(leg);
        }
    }

    if !batches.is_empty() {
        let len = data.len() + batches.iter().map(|batch| batch.len()).sum::<usize>();
        let mut rows = Vec::with_capacity(len);
        rows.extend_from_slice(&data);
        for batch in batches {
            rows.extend_from_slice(&batch);
        }

        data = rows.into();
    }

    sort_series(&mut data, key);
    Some(data)
}

pub(super) fn sort_series<T: Clone, K: Ord>(data: &mut BatchView<T>, key: impl Fn(&T) -> K) {
    if !data.is_sorted_by_key(&key) {
        data.make_mut().sort_by_key(key);
    }
}

fn merge_instrument_data(
    mut data: Vec<InstrumentAny>,
    legs: impl Iterator<Item = DataResponse>,
) -> Option<Vec<InstrumentAny>> {
    for leg in legs {
        match leg {
            DataResponse::Instrument(r) => data.push(r.data),
            DataResponse::Instruments(r) => data.extend(r.data),
            _ => return None,
        }
    }

    Some(data)
}

fn custom_response_data(resp: &CustomDataResponse, parent_id: UUID4) -> Option<Vec<CustomData>> {
    if let Some(data) = resp.data.as_ref().downcast_ref::<Vec<CustomData>>() {
        return Some(data.clone());
    }

    if let Some(data) = resp.data.as_ref().downcast_ref::<CustomData>() {
        return Some(vec![data.clone()]);
    }

    if let Some(data) = resp.data.as_ref().downcast_ref::<Vec<Data>>() {
        let mut custom = Vec::with_capacity(data.len());
        for item in data {
            let Data::Custom(value) = item else {
                log::error!("Custom data pipeline {parent_id} received non-custom data {item:?}");
                return None;
            };

            custom.push(value.clone());
        }

        return Some(custom);
    }

    log::error!(
        "Custom data pipeline {parent_id} received unsupported payload for {}",
        resp.data_type,
    );
    None
}

pub(super) fn parent_request_window(
    parent: Option<&RequestCommand>,
) -> (Option<UnixNanos>, Option<UnixNanos>) {
    let Some(parent) = parent else {
        return (None, None);
    };

    let (start, end) = match parent {
        RequestCommand::Join(cmd) => (cmd.start, cmd.end),
        _ => request_dates(parent),
    };

    (
        start.map(datetime_to_unix_nanos_or_zero),
        end.map(datetime_to_unix_nanos_or_zero),
    )
}

pub(super) fn datetime_to_unix_nanos_or_zero(dt: jiff::Timestamp) -> UnixNanos {
    UnixNanos::from(u64::try_from(dt.as_nanosecond().max(0)).unwrap_or(0))
}

pub(super) fn rebind_response_correlation(mut resp: DataResponse, new_id: UUID4) -> DataResponse {
    match &mut resp {
        DataResponse::Data(r) => r.correlation_id = new_id,
        DataResponse::Instrument(r) => r.correlation_id = new_id,
        DataResponse::Instruments(r) => r.correlation_id = new_id,
        DataResponse::Book(r) => r.correlation_id = new_id,
        DataResponse::BookDeltas(r) => r.correlation_id = new_id,
        DataResponse::BookDepth(r) => r.correlation_id = new_id,
        DataResponse::Quotes(r) => r.correlation_id = new_id,
        DataResponse::Trades(r) => r.correlation_id = new_id,
        DataResponse::FundingRates(r) => r.correlation_id = new_id,
        DataResponse::OptionChainReferencePrice(r) => r.correlation_id = new_id,
        DataResponse::Bars(r) => r.correlation_id = new_id,
    }

    resp
}

// Reuse the last definition for runs of a single instrument, including
// responses whose rows expand a requested parent symbol.
pub(super) fn filter_response(response: &mut DataResponse, cache: &Cache) -> anyhow::Result<bool> {
    let mut last = None;
    let mut lookup = |id: InstrumentId| -> anyhow::Result<Option<ContractWindow>> {
        if id.venue.as_str() != "MOEX" {
            return Ok(None);
        }

        if let Some((previous, window)) = last
            && previous == id
        {
            return Ok(window);
        }
        let window = cache
            .instrument(&id)
            .map(ContractWindow::from_instrument)
            .transpose()?
            .flatten();
        last = Some((id, window));
        Ok(window)
    };

    match response {
        DataResponse::Bars(r) => filter_rows(&mut r.data, |row| {
            ContractWindow::accepts(DataRef::Bar(row), &mut lookup)
        }),
        DataResponse::Quotes(r) => filter_rows(&mut r.data, |row| {
            ContractWindow::accepts(DataRef::Quote(row), &mut lookup)
        }),
        DataResponse::Trades(r) => filter_rows(&mut r.data, |row| {
            ContractWindow::accepts(DataRef::Trade(row), &mut lookup)
        }),
        DataResponse::FundingRates(r) => filter_rows(&mut r.data, |row| {
            ContractWindow::accepts(DataRef::FundingRate(row), &mut lookup)
        }),
        DataResponse::BookDepth(r) => filter_rows(&mut r.data, |row| {
            ContractWindow::accepts(DataRef::BookDepth(row), &mut lookup)
        }),
        DataResponse::BookDeltas(r) => {
            // A delta stream can continue in another envelope. Never remove
            // individual updates and leave a plausible but incomplete book.
            for row in r.data.iter() {
                anyhow::ensure!(
                    ContractWindow::accepts(DataRef::BookDelta(row), &mut lookup)?,
                    "Book delta outside contract lifetime for {}",
                    row.instrument_id
                );
            }
            Ok(false)
        }
        DataResponse::Book(r) => {
            if let Some(issue) = lookup(r.data.instrument_id)? {
                anyhow::ensure!(
                    issue.contains_time(r.data.min_event_time())
                        && issue.contains_time(r.data.ts_last),
                    "Book outside contract lifetime for {}",
                    r.data.instrument_id
                );
            }
            Ok(false)
        }
        DataResponse::Data(r) if r.data_type.type_name() == "MoexIndicativeRate" => {
            let rows = custom_response_data(r, r.correlation_id)
                .ok_or_else(|| anyhow::anyhow!("Invalid MOEX fixing response"))?;

            for row in rows {
                anyhow::ensure!(
                    row.data_type.type_name() == r.data_type.type_name()
                        && row.data_type.identifier() == r.data_type.identifier(),
                    "Unexpected MOEX fixing series"
                );
                ContractWindow::accepts(DataRef::Custom(&row), &mut lookup)?;
            }
            Ok(false)
        }
        DataResponse::Data(r)
            if matches!(
                r.data_type.type_name(),
                "MoexFuturesSettlement" | "MoexOptionSettlement"
            ) =>
        {
            let rows = custom_response_data(r, r.correlation_id)
                .ok_or_else(|| anyhow::anyhow!("Invalid MOEX settlement response"))?;
            let count = rows.len();
            let mut retained = Vec::new();

            for row in rows {
                anyhow::ensure!(
                    row.data_type.type_name() == r.data_type.type_name(),
                    "Unexpected MOEX settlement type"
                );

                if ContractWindow::accepts(DataRef::Custom(&row), &mut lookup)? {
                    retained.push(row);
                }
            }

            if count == retained.len() {
                return Ok(false);
            }
            r.data = Arc::new(retained);
            Ok(true)
        }
        _ => Ok(false),
    }
}

// Keep contiguous payloads as views. Allocate only for disjoint runs.
fn filter_rows<T: Clone>(
    rows: &mut BatchView<T>,
    mut keep: impl FnMut(&T) -> anyhow::Result<bool>,
) -> anyhow::Result<bool> {
    let mut start = None;
    let mut end = 0;
    let mut disjoint = Vec::new();

    for (index, row) in rows.iter().enumerate() {
        if !keep(row)? {
            continue;
        }

        if let Some(first) = start
            && end != index
            && disjoint.is_empty()
        {
            disjoint.extend_from_slice(&rows[first..end]);
        }

        if !disjoint.is_empty() {
            disjoint.push(row.clone());
        }
        start.get_or_insert(index);
        end = index + 1;
    }

    if rows.is_empty() || (start == Some(0) && end == rows.len() && disjoint.is_empty()) {
        return Ok(false);
    }
    *rows = if disjoint.is_empty() {
        rows.slice(start.unwrap_or(0), end)
    } else {
        disjoint.into()
    };
    Ok(true)
}

#[cfg(test)]
mod tests {
    use nautilus_common::messages::data::BookDeltasResponse;
    use nautilus_core::UUID4;
    use nautilus_model::{
        data::OrderBookDelta, identifiers::ClientId, instruments::stubs::futures_contract_es,
    };
    use rstest::rstest;

    use super::*;

    #[rstest]
    fn filter_preserves_view_bounds_and_disjoint_order() {
        let data = BatchView::from(vec![99, 1, 2, 3, 4, 5, 6, 99]);
        let mut rows = data.slice(1, 7);
        assert!(!filter_rows(&mut rows, |_| Ok(true)).unwrap());
        assert!(filter_rows(&mut rows, |n| Ok(*n > 1 && *n < 6)).unwrap());
        assert!(Arc::ptr_eq(data.arc(), rows.arc()));
        assert_eq!(&rows[..], &[2, 3, 4, 5]);
        assert!(filter_rows(&mut rows, |n| Ok(*n != 3)).unwrap());
        assert_eq!(&rows[..], &[2, 4, 5]);
        assert!(filter_rows(&mut rows, |_| Ok(false)).unwrap());
        assert!(rows.is_empty());
    }

    #[rstest]
    fn reject_moex_contract_book_with_current_last_event_and_prior_bid() {
        use nautilus_common::messages::data::BookResponse;
        use nautilus_model::{
            data::BookOrder,
            enums::{BookType, OrderSide},
            orderbook::OrderBook,
            types::{Price, Quantity},
        };

        let mut contract = futures_contract_es(Some(10.into()), Some(20.into()));
        let id = InstrumentId::from("SiM8-SPBFUT.MOEX");
        contract.id = id;
        let mut cache = Cache::default();
        cache
            .add_instrument(InstrumentAny::FuturesContract(contract))
            .unwrap();
        let mut book = OrderBook::new(id, BookType::L2_MBP);
        let bid = BookOrder::new(OrderSide::Buy, Price::from("100.00"), Quantity::from(1), 1);
        let ask = BookOrder::new(OrderSide::Sell, Price::from("101.00"), Quantity::from(1), 2);
        book.add(bid, 0, 1, 9.into());
        book.add(ask, 0, 2, 10.into());
        let mut response = DataResponse::Book(BookResponse::new(
            UUID4::new(),
            ClientId::from("MOEX"),
            id,
            book,
            None,
            None,
            30.into(),
            None,
        ));
        assert!(
            filter_response(&mut response, &cache)
                .unwrap_err()
                .to_string()
                .contains("outside contract lifetime")
        );
    }

    #[rstest]
    fn reject_book_deltas_across_issues() {
        let mut contract = futures_contract_es(None, None);
        let mut cache = Cache::default();
        let id = InstrumentId::from("SiM8-SPBFUT.MOEX");
        contract.id = id;
        contract.activation_ns = 10.into();
        contract.expiration_ns = 20.into();
        cache
            .add_instrument(InstrumentAny::FuturesContract(contract))
            .unwrap();
        let mut response = DataResponse::BookDeltas(BookDeltasResponse::new(
            UUID4::new(),
            ClientId::from("MOEX"),
            id,
            vec![
                OrderBookDelta::clear(id, 1, 9.into(), 30.into()),
                OrderBookDelta::clear(id, 2, 10.into(), 30.into()),
            ],
            None,
            None,
            30.into(),
            None,
        ));
        assert!(
            filter_response(&mut response, &cache)
                .unwrap_err()
                .to_string()
                .contains("outside contract lifetime")
        );
    }
}

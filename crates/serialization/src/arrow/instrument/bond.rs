// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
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
//! Lossless versioned bond metadata payload with catalog identity and time columns.
//! Source terms must be validated separately before economic use.

use std::{borrow::Borrow, collections::HashMap, sync::Arc};

use arrow::{
    array::{Array, StringArray, StringBuilder, UInt64Array},
    datatypes::{DataType, Field, Schema},
    error::ArrowError,
    record_batch::RecordBatch,
};
use nautilus_model::instruments::{Bond, Instrument};

use crate::arrow::{
    ArrowSchemaProvider, EncodeToRecordBatch, EncodingError, KEY_INSTRUMENT_ID,
    extract_column_by_name, metadata_with_type_name, record_batch_with_timestamps,
    record_batch_with_u64_timestamps, timestamp_data_type,
};

const PAYLOAD: &str = "bond_definition_v1";

impl ArrowSchemaProvider for Bond {
    fn get_schema(metadata: Option<HashMap<String, String>>) -> Schema {
        Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Utf8, false),
                Field::new(PAYLOAD, DataType::Utf8, false),
                Field::new("ts_event", timestamp_data_type(), false),
                Field::new("ts_init", timestamp_data_type(), false),
            ],
            metadata_with_type_name("Bond", metadata),
        )
    }
}

impl EncodeToRecordBatch for Bond {
    fn encode_batch<T>(
        metadata: &HashMap<String, String>,
        data: &[T],
    ) -> Result<RecordBatch, ArrowError>
    where
        T: Borrow<Self>,
    {
        let mut ids = StringBuilder::new();
        let mut payloads = StringBuilder::new();
        let mut events = UInt64Array::builder(data.len());
        let mut inits = UInt64Array::builder(data.len());
        for bond in data.iter().map(Borrow::borrow) {
            let id = bond.id().to_string();

            if metadata
                .get(KEY_INSTRUMENT_ID)
                .is_some_and(|expected| expected != &id)
            {
                return Err(ArrowError::InvalidArgumentError(
                    "bond metadata identity mismatch".into(),
                ));
            }
            ids.append_value(id);
            payloads.append_value(
                serde_json::to_string(bond)
                    .map_err(|e| ArrowError::InvalidArgumentError(e.to_string()))?,
            );
            events.append_value(bond.ts_event().as_u64());
            inits.append_value(bond.ts_init().as_u64());
        }
        record_batch_with_timestamps(
            Self::get_schema(Some(metadata.clone())).into(),
            vec![
                Arc::new(ids.finish()),
                Arc::new(payloads.finish()),
                Arc::new(events.finish()),
                Arc::new(inits.finish()),
            ],
        )
    }

    fn metadata(&self) -> HashMap<String, String> {
        metadata_with_type_name(
            "Bond",
            Some(HashMap::from([(
                KEY_INSTRUMENT_ID.to_owned(),
                self.id().to_string(),
            )])),
        )
    }
}

/// Restores structural metadata, not economic authority.
///
/// # Errors
/// Returns an error if it encounters nulls, malformed payloads, and conflicting identity or
/// timestamps.
pub fn decode_bond_batch(
    metadata: &HashMap<String, String>,
    batch: &RecordBatch,
) -> Result<Vec<Bond>, EncodingError> {
    let batch = record_batch_with_u64_timestamps(batch)?;
    let ids = extract_column_by_name::<StringArray>(&batch, "id", DataType::Utf8)?;
    let payloads = extract_column_by_name::<StringArray>(&batch, PAYLOAD, DataType::Utf8)?;
    let events = extract_column_by_name::<UInt64Array>(&batch, "ts_event", DataType::UInt64)?;
    let inits = extract_column_by_name::<UInt64Array>(&batch, "ts_init", DataType::UInt64)?;
    (0..batch.num_rows())
        .map(|row| {
            let err =
                |message: &str| EncodingError::ParseError(PAYLOAD, format!("row {row}: {message}"));

            if ids.is_null(row)
                || payloads.is_null(row)
                || events.is_null(row)
                || inits.is_null(row)
            {
                return Err(err("null required bond field"));
            }
            let bond: Bond =
                serde_json::from_str(payloads.value(row)).map_err(|e| err(&e.to_string()))?;
            if ids.value(row) != bond.id().to_string()
                || events.value(row) != bond.ts_event().as_u64()
                || inits.value(row) != bond.ts_init().as_u64()
                || metadata
                    .get(KEY_INSTRUMENT_ID)
                    .is_some_and(|id| id.as_str() != ids.value(row))
            {
                return Err(err("bond identity or clock mismatch"));
            }
            Ok(bond)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        financial::{DatedTerms, MarginRates, MoneyTerms, QuoteConvention, TermsBook},
        identifiers::Symbol,
        instruments::InstrumentAny,
    };
    use rust_decimal::Decimal;

    use super::*;

    #[rstest::rstest]
    fn everdeep_bond_arrow_roundtrip() {
        let currency = "RUB".parse().unwrap();
        let instrument = "OFZ.MOEX".parse().unwrap();
        let book = TermsBook::new(vec![DatedTerms {
            id: "bond".into(),
            instrument,
            effective_from: 1_u64.into(),
            effective_to: None,
            available_at: 1_u64.into(),
            source_sha256: "a".repeat(64),
            supersedes: None,
            money: MoneyTerms {
                currency,
                lot_size: Decimal::from(10),
                quantity_increment: Decimal::ONE,
                price_increment: Decimal::new(1, 2),
                margin: MarginRates::default(),
                quotation: QuoteConvention::CleanPercent {
                    nominal: Decimal::from(1000),
                    nominal_currency: currency,
                    nominal_fx: None,
                },
            },
        }])
        .unwrap();
        let bond = Bond::new(
            instrument,
            Symbol::from("OFZ"),
            1_u64.into(),
            100_u64.into(),
            2_u64.into(),
            3_u64.into(),
            2,
            &book,
        )
        .unwrap();
        let value = InstrumentAny::Bond(bond.clone());
        let batch =
            InstrumentAny::encode_batch(&value.metadata(), std::slice::from_ref(&value)).unwrap();
        let restored =
            super::super::decode_instrument_any_batch(&value.metadata(), &batch).unwrap();
        assert!(value.same_definition(&restored[0]));
        let InstrumentAny::Bond(restored) = &restored[0] else {
            panic!("bond missing");
        };
        restored.validate_definition(&book).unwrap();
        assert_eq!(restored, &bond);
        let mut wrong = value.metadata();
        wrong.insert(KEY_INSTRUMENT_ID.into(), "OTHER.MOEX".into());
        assert!(decode_bond_batch(&wrong, &batch).is_err());
    }
}

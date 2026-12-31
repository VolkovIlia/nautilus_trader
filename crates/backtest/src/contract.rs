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

//! Issue boundaries for MOEX symbols reused across derivative maturities.

use ahash::AHashMap;
use nautilus_data::contract::ContractWindow as Issue;
use nautilus_model::{
    data::{Data, DataBatch, DataRef, NautilusDataType},
    identifiers::InstrumentId,
    instruments::{Instrument, InstrumentAny},
};

#[derive(Clone, Debug, Default)]
pub(crate) struct ContractWindows(AHashMap<InstrumentId, Issue>);

impl ContractWindows {
    pub(crate) fn check_definition(
        &self,
        instrument: &InstrumentAny,
    ) -> anyhow::Result<Option<Issue>> {
        let issue = Issue::from_instrument(instrument)?;
        let id = instrument.id();

        if let Some(previous) = self.0.get(&id) {
            anyhow::ensure!(
                Some(previous) == issue.as_ref(),
                "Ambiguous contract lifetime for {id}"
            );
        }
        Ok(issue)
    }

    pub(crate) fn insert(&mut self, id: InstrumentId, issue: Issue) {
        self.0.insert(id, issue);
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(crate) fn includes(&self, row: DataRef<'_>) -> anyhow::Result<bool> {
        if self.is_empty() && !matches!(row, DataRef::Custom(_)) {
            return Ok(true);
        }

        Issue::accepts(row, |id| Ok(self.0.get(&id).copied()))
    }

    pub(crate) fn retain(&self, data: &mut Vec<Data>) -> anyhow::Result<()> {
        let mut retained = 0;

        for index in 0..data.len() {
            if self.includes(DataRef::from(&data[index]))? {
                if retained != index {
                    data.swap(index, retained);
                }
                retained += 1;
            }
        }
        data.truncate(retained);
        Ok(())
    }

    pub(crate) fn filter_batch(&self, batch: DataBatch) -> anyhow::Result<Option<DataBatch>> {
        if self.is_empty() || batch.is_empty() {
            return Ok(Some(batch));
        }
        let mut first = None;
        let mut end = 0;
        let mut disjoint = Vec::new();

        for index in 0..batch.len() {
            let item = batch.get(index).expect("index within batch");

            if !self.includes(item)? {
                continue;
            }

            // Preserve a typed slice for contiguous runs, including the common
            // case where only the prefix belongs to a previous issue.
            if let Some(start) = first
                && end != index
                && disjoint.is_empty()
            {
                disjoint = batch.slice(start, end).to_data_vec_for_compat();
            }

            if !disjoint.is_empty() {
                disjoint.push(item.to_owned_data());
            }
            first.get_or_insert(index);
            end = index + 1;
        }

        if let Some(row) = disjoint.first() {
            return DataBatch::from_data_vec_for_type(&NautilusDataType::from_data(row), disjoint)
                .map(Some);
        }
        Ok(first.map(|start| batch.slice(start, end)))
    }

    pub(crate) fn validate(&self, row: DataRef<'_>) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.includes(row)?,
            "Data outside contract lifetime for {}",
            row.instrument_id()
        );
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nautilus_model::{
        data::{Bar, QuoteTick},
        enums::AssetClass,
        identifiers::Symbol,
        instruments::FuturesContract,
        types::{Currency, Price, Quantity},
    };
    use rstest::rstest;

    use super::*;

    fn future(id: &str) -> InstrumentAny {
        InstrumentAny::FuturesContract(
            FuturesContract::builder()
                .instrument_id(InstrumentId::from(id))
                .raw_symbol(Symbol::from("SiM8"))
                .asset_class(AssetClass::FX)
                .underlying("USD/RUB".into())
                .activation_ns(10_u64.into())
                .expiration_ns(20_u64.into())
                .currency(Currency::RUB())
                .price_precision(0)
                .price_increment(Price::from("1"))
                .multiplier(Quantity::from(1))
                .lot_size(Quantity::from(1))
                .ts_event(1_u64.into())
                .ts_init(1_u64.into())
                .build()
                .unwrap(),
        )
    }

    fn quote(id: InstrumentId, event: u64) -> QuoteTick {
        QuoteTick::new(
            id,
            Price::from("100"),
            Price::from("101"),
            Quantity::from(1),
            Quantity::from(1),
            event.into(),
            50.into(),
        )
    }

    #[rstest]
    fn typed_and_owned_replay_keep_event_order_across_disjoint_issues() {
        let contract = future("SiM8-SPBFUT.MOEX");
        let other = future("SiM8-SPBFUT.TEST");
        let mut windows = ContractWindows::default();
        assert!(windows.check_definition(&other).unwrap().is_none());
        let issue = windows.check_definition(&contract).unwrap().unwrap();
        windows.insert(contract.id(), issue);
        let id = contract.id();
        let quotes = vec![
            quote(id, 9),
            quote(id, 10),
            quote(id, 20),
            quote(other.id(), 1),
            quote(id, 19),
        ];
        let expected = vec![quotes[1], quotes[3], quotes[4]];
        let mut owned = quotes.iter().copied().map(Data::Quote).collect();
        windows.retain(&mut owned).unwrap();
        assert_eq!(
            owned,
            expected
                .iter()
                .copied()
                .map(Data::Quote)
                .collect::<Vec<_>>()
        );
        let batch = DataBatch::Quote(quotes.into());
        assert!(windows.filter_batch(batch.slice(0, 1)).unwrap().is_none());
        let DataBatch::Quote(filtered) = windows.filter_batch(batch).unwrap().unwrap() else {
            panic!("expected quotes");
        };
        assert_eq!(&filtered[..], expected.as_slice());
    }

    #[rstest]
    fn end_stamped_bars_use_the_right_closed_interval() {
        let contract = future("SiM8-SPBFUT.MOEX");
        let issue = Issue::from_instrument(&contract).unwrap().unwrap();
        let price = Price::from("100");

        for (event, accepted) in [
            (9_u64, false),
            (10, false),
            (11, true),
            (20, true),
            (21, false),
        ] {
            let bar = Bar::new(
                "SiM8-SPBFUT.MOEX-1-MINUTE-LAST-EXTERNAL".parse().unwrap(),
                price,
                price,
                price,
                price,
                Quantity::from(1),
                event.into(),
                50.into(),
            );
            assert_eq!(
                Issue::accepts(DataRef::Bar(&bar), |_| Ok(Some(issue))).unwrap(),
                accepted
            );
        }
        let mut changed = contract;
        let InstrumentAny::FuturesContract(f) = &mut changed else {
            unreachable!()
        };
        f.expiration_ns = 30.into();
        assert!(Issue::accepts(DataRef::Instrument(&changed), |_| Ok(Some(issue))).is_err());
    }
}

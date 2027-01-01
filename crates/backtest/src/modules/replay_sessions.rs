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

//! Point-in-time trading permissions for scheduled venues with executable L3 books.

use std::collections::{BTreeMap, BTreeSet};

use nautilus_core::UnixNanos;
use nautilus_model::{
    data::InstrumentStatus, enums::MarketStatusAction, identifiers::InstrumentId,
};

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Session {
    event: UnixNanos,
    received: UnixNanos,
    trading: bool,
    reopened: Option<(UnixNanos, UnixNanos)>,
}

#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub(super) struct ReplaySessions(BTreeMap<InstrumentId, Session>);

impl ReplaySessions {
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub(super) fn validate_checkpoint(
        &self,
        at: UnixNanos,
        instruments: &BTreeSet<InstrumentId>,
    ) -> anyhow::Result<()> {
        for (id, state) in &self.0 {
            anyhow::ensure!(
                instruments.contains(id)
                    && !state.event.is_zero()
                    && state.event <= state.received
                    && state.received <= at
                    && state.reopened.is_none_or(|(event, received)| {
                        state.trading
                            && !event.is_zero()
                            && event <= received
                            && event <= state.event
                            && received <= state.received
                    }),
                "invalid scheduled session checkpoint"
            );
        }
        Ok(())
    }

    // The cache can evict a pause and the first trading status after it.
    // In that case the financial owner still retains the reopening boundary.
    pub(super) fn check_history(&self, rows: &[InstrumentStatus]) -> anyhow::Result<()> {
        let mut visible = Self::default();

        for row in rows {
            visible.observe(row)?;
        }
        anyhow::ensure!(
            self.0.len() == visible.0.len()
                && self.0.iter().all(|(id, state)| {
                    visible.0.get(id).is_some_and(|last| {
                        last.event == state.event
                            && last.received == state.received
                            && last.trading == state.trading
                            && (last.reopened.is_none() || last.reopened == state.reopened)
                    })
                }),
            "scheduled session and status history disagree"
        );
        Ok(())
    }

    pub(super) fn observe(&mut self, status: &InstrumentStatus) -> anyhow::Result<()> {
        let id = status.instrument_id;
        let event = status.ts_event;
        let received = status.ts_init;
        let previous = self.0.get(&id);
        anyhow::ensure!(
            !event.is_zero()
                && event <= received
                && previous.is_none_or(|old| event >= old.event && received >= old.received),
            "invalid or regressing scheduled instrument status"
        );
        anyhow::ensure!(
            status.is_short_sell_restricted != Some(true)
                && status.action != MarketStatusAction::ShortSellRestrictionChange,
            "scheduled matching does not support short-sale restriction changes"
        );
        // The adapter publishes Trading for regular execution. Auction and
        // unknown states must not silently enable continuous matching.
        let trading =
            status.action == MarketStatusAction::Trading && status.is_trading != Some(false);
        anyhow::ensure!(
            previous.is_none_or(|old| old.event != event || old.trading == trading),
            "conflicting scheduled instrument status at one event time"
        );
        let reopened = match previous {
            Some(old) if !old.trading && trading => Some((event, received)),
            Some(old) if trading => old.reopened,
            _ => None,
        };
        self.0.insert(
            id,
            Session {
                event,
                received,
                trading,
                reopened,
            },
        );
        Ok(())
    }

    // Schedules with no status observations retain their existing calendar rules.
    pub(super) fn check_submission(&self, id: InstrumentId) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.0.get(&id).is_none_or(|state| state.trading),
            "scheduled instrument is not trading: {id}"
        );
        Ok(())
    }

    pub(super) fn can_match(
        &self,
        id: InstrumentId,
        event: UnixNanos,
        received: Option<UnixNanos>,
    ) -> bool {
        self.0.get(&id).is_none_or(|state| {
            state.trading
                && state.reopened.is_none_or(|(opened, known)| {
                    event >= opened && received.is_some_and(|at| at >= known)
                })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(action: MarketStatusAction, event: u64, received: u64) -> InstrumentStatus {
        InstrumentStatus::new(
            InstrumentId::from("FUT.MOEX"),
            action,
            event.into(),
            received.into(),
            None,
            None,
            None,
            None,
            None,
        )
    }

    #[rstest::rstest]
    fn scheduled_status_checkpoint_preserves_reopening_after_cache_eviction() {
        let mut sessions = ReplaySessions::default();
        let halt = status(MarketStatusAction::Pause, 2, 3);
        let id = halt.instrument_id;
        let ids = [id].into_iter().collect();
        let open = status(MarketStatusAction::Trading, 5, 6);
        let latest = status(MarketStatusAction::Trading, 7, 8);
        sessions.observe(&halt).unwrap();
        sessions.observe(&open).unwrap();
        sessions.observe(&latest).unwrap();
        let bytes = serde_json::to_vec(&sessions).unwrap();
        let restored: ReplaySessions = serde_json::from_slice(&bytes).unwrap();
        restored.validate_checkpoint(8_u64.into(), &ids).unwrap();
        assert!(restored.validate_checkpoint(7_u64.into(), &ids).is_err());
        assert!(
            restored
                .validate_checkpoint(8_u64.into(), &BTreeSet::new())
                .is_err()
        );
        restored.check_history(&[latest]).unwrap();
        restored.check_history(&[halt, open, latest]).unwrap();
        assert!(restored.check_history(&[halt, latest]).is_err());
        assert!(restored.check_history(&[]).is_err());
        assert!(!restored.can_match(id, 4_u64.into(), Some(8_u64.into())));
        assert!(!restored.can_match(id, 5_u64.into(), Some(5_u64.into())));
        assert!(restored.can_match(id, 5_u64.into(), Some(6_u64.into())));
    }

    #[rstest::rstest]
    #[case(MarketStatusAction::Pause)]
    #[case(MarketStatusAction::Halt)]
    #[case(MarketStatusAction::Suspend)]
    #[case(MarketStatusAction::Cross)]
    #[case(MarketStatusAction::Close)]
    #[case(MarketStatusAction::None)]
    fn scheduled_status_requires_fresh_liquidity_after_reopen(#[case] action: MarketStatusAction) {
        let mut sessions = ReplaySessions::default();
        let halt = status(action, 2, 3);
        let id = halt.instrument_id;
        sessions.observe(&halt).unwrap();
        assert!(sessions.check_submission(id).is_err());
        assert!(!sessions.can_match(id, 3_u64.into(), Some(3_u64.into())));
        assert!(
            sessions
                .check_submission(InstrumentId::from("OTHER.MOEX"))
                .is_ok()
        );

        for (event, received) in [(1, 4), (2, 5), (5, 4), (0, 4)] {
            assert!(
                sessions
                    .observe(&status(MarketStatusAction::Trading, event, received))
                    .is_err()
            );
            assert!(sessions.check_submission(id).is_err());
        }
        sessions
            .observe(&status(MarketStatusAction::Trading, 5, 6))
            .unwrap();
        sessions.check_submission(id).unwrap();
        assert!(!sessions.can_match(id, 4_u64.into(), Some(7_u64.into())));
        assert!(!sessions.can_match(id, 5_u64.into(), Some(5_u64.into())));
        assert!(sessions.can_match(id, 5_u64.into(), Some(6_u64.into())));
        sessions
            .observe(&status(MarketStatusAction::Trading, 7, 8))
            .unwrap();
        assert!(!sessions.can_match(id, 4_u64.into(), Some(8_u64.into())));
        assert!(sessions.can_match(id, 5_u64.into(), Some(6_u64.into())));
    }

    #[rstest::rstest]
    fn scheduled_status_rejects_short_restrictions_and_respects_trading_flag() {
        let mut sessions = ReplaySessions::default();
        let mut closed = status(MarketStatusAction::Trading, 1, 1);
        closed.is_trading = Some(false);
        sessions.observe(&closed).unwrap();

        let mut update = status(MarketStatusAction::Trading, 2, 2);
        update.is_short_sell_restricted = Some(true);
        assert!(sessions.observe(&update).is_err());
        assert!(
            sessions
                .observe(&status(
                    MarketStatusAction::ShortSellRestrictionChange,
                    2,
                    2
                ))
                .is_err()
        );
        assert!(sessions.check_submission(closed.instrument_id).is_err());
    }
}

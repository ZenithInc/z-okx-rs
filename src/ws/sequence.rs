use crate::types::{BookAction, InstrumentId};
use std::collections::HashMap;

/// Result of validating an order-book sequence transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SequenceCheck {
    Accepted,
    AwaitingSnapshot,
    Gap { expected: i64, actual: i64 },
}

/// Per-instrument `seqId`/`prevSeqId` continuity tracker.
#[derive(Debug, Default)]
pub struct SequenceTracker {
    last: HashMap<InstrumentId, i64>,
}

impl SequenceTracker {
    pub fn observe(
        &mut self,
        instrument: &InstrumentId,
        action: &BookAction,
        sequence_id: i64,
        previous_sequence_id: i64,
    ) -> SequenceCheck {
        if matches!(action, BookAction::Snapshot) {
            self.last.insert(instrument.clone(), sequence_id);
            return SequenceCheck::Accepted;
        }
        let Some(expected) = self.last.get(instrument).copied() else {
            return SequenceCheck::AwaitingSnapshot;
        };
        if previous_sequence_id != expected {
            self.last.remove(instrument);
            return SequenceCheck::Gap {
                expected,
                actual: previous_sequence_id,
            };
        }
        self.last.insert(instrument.clone(), sequence_id);
        SequenceCheck::Accepted
    }

    pub fn reset(&mut self, instrument: &InstrumentId) {
        self.last.remove(instrument);
    }

    pub fn clear(&mut self) {
        self.last.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_snapshot_and_contiguous_updates() {
        let instrument = InstrumentId::new("BTC-USDT").expect("instrument");
        let mut tracker = SequenceTracker::default();
        assert_eq!(
            tracker.observe(&instrument, &BookAction::Snapshot, 10, -1),
            SequenceCheck::Accepted
        );
        assert_eq!(
            tracker.observe(&instrument, &BookAction::Update, 11, 10),
            SequenceCheck::Accepted
        );
    }

    #[test]
    fn gap_invalidates_state_until_snapshot() {
        let instrument = InstrumentId::new("BTC-USDT").expect("instrument");
        let mut tracker = SequenceTracker::default();
        tracker.observe(&instrument, &BookAction::Snapshot, 10, -1);
        assert_eq!(
            tracker.observe(&instrument, &BookAction::Update, 12, 9),
            SequenceCheck::Gap {
                expected: 10,
                actual: 9
            }
        );
        assert_eq!(
            tracker.observe(&instrument, &BookAction::Update, 13, 12),
            SequenceCheck::AwaitingSnapshot
        );
    }
}

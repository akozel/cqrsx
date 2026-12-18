//! The first version of the fact: the refund in whole euros.
use crate::shared::domain::{ConcertId, venue::SeatId};
use cqrsx_core::domain::event::event;
use serde::Deserialize;
use uuid::Uuid;

/// A cancelled ticket as release 1 stored it. Stored events never change: this struct is only
/// read, and [`TicketCancelled`](super::TicketCancelled) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[event(name = "TicketCancelled", version = 1)]
pub struct TicketCancelledV1 {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    /// The refund, in whole euros.
    pub refund: u32,
}

#[cfg(test)]
pub(crate) mod tests {
    use super::TicketCancelledV1;
    use cqrsx_core::testing::stored::assert_event_sample;

    /// The event as release 1 stored it; the test of the next version reads it through the step.
    pub(crate) const SAMPLE_V1: &str = r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","refund":80}"#;

    #[test]
    pub(super) fn event_sample() {
        assert_event_sample::<TicketCancelledV1>(SAMPLE_V1);
    }
}

//! The first version of the fact: the refund in whole euros.
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::event;
use serde::Deserialize;
use uuid::Uuid;

/// A cancellation as release 1 stored it. Stored events never change: this struct is only read,
/// and [`BookingCancelled`](super::BookingCancelled) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[event(name = "BookingCancelled", version = 1)]
pub struct BookingCancelledV1 {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    /// The price paid at the booking, taken from history, in whole euros.
    pub refund: u32,
}

#[cfg(test)]
pub(crate) mod tests {
    use super::BookingCancelledV1;
    use cqrsx_core::testing::stored::assert_event_sample;

    /// The event as release 1 stored it; the test of the next version reads it through the step.
    pub(crate) const SAMPLE_V1: &str = r#"{"seat":"B4","fan_id":"fox","booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","refund":80}"#;

    #[test]
    pub(super) fn event_sample() {
        assert_event_sample::<BookingCancelledV1>(SAMPLE_V1);
    }
}

//! The first version of the fact: the price in whole euros.
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::event;
use serde::Deserialize;
use uuid::Uuid;

/// A seat as release 1 stored it. Stored events never change: this struct is only read, and
/// [`SeatBooked`](super::SeatBooked) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[event(name = "SeatBooked", version = 1)]
pub struct SeatBookedV1 {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub fan_name: String,
    pub booking_id: Uuid,
    /// The price paid, in whole euros.
    pub price: u32,
}

#[cfg(test)]
pub(crate) mod tests {
    use super::SeatBookedV1;
    use cqrsx_core::testing::stored::assert_event_sample;

    /// The event as release 1 stored it; the test of the next version reads it through the step.
    pub(crate) const SAMPLE_V1: &str = r#"{"seat":"B4","fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001","price":80}"#;

    #[test]
    pub(super) fn event_sample() {
        assert_event_sample::<SeatBookedV1>(SAMPLE_V1);
    }
}

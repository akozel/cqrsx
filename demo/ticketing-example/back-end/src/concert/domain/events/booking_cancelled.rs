//! Fact: a booking has been given back and the seat is free again. The
//! [reactions](crate::concert::application::reactions) of the concert plan the task that records
//! the cancellation in the fan's ledger, and the task commits with this event.
pub mod v1;

use self::v1::BookingCancelledV1;
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[event(name = "BookingCancelled", version = 2, previous = BookingCancelledV1)]
pub struct BookingCancelled {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    /// The price paid at the booking, taken from history, in cents.
    pub refund_cents: u64,
}

/// The step from version 1: whole euros become cents.
impl From<BookingCancelledV1> for BookingCancelled {
    fn from(v1: BookingCancelledV1) -> Self {
        Self {
            seat: v1.seat,
            fan_id: v1.fan_id,
            booking_id: v1.booking_id,
            cancellation_id: v1.cancellation_id,
            refund_cents: u64::from(v1.refund) * 100,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{BookingCancelled, v1::tests::SAMPLE_V1};
    use cqrsx_core::testing::stored::{assert_event_roundtrip, assert_event_upcast};

    const SAMPLE_V2: &str = r#"{"seat":"B4","fan_id":"fox","booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","refund_cents":8000}"#;

    #[test]
    pub(super) fn event_sample() {
        assert_event_roundtrip::<BookingCancelled>(SAMPLE_V2);
    }

    #[test]
    pub(super) fn event_upcast() {
        // A refund of 80 euros is 8000 cents.
        assert_event_upcast::<BookingCancelled>(SAMPLE_V1, SAMPLE_V2);
    }
}

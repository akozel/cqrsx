//! Fact: a booking has been given back and the seat is free again. The
//! [reactions](crate::concert::application::reactions) of the concert plan the task that records
//! the cancellation in the fan's ledger, and the task commits with this event.
pub mod v1;

use self::v1::BookingCancelledV1;
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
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

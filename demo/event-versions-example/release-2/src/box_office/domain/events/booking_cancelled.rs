//! Fact: a booking has been given back and the seat is free again.
pub mod v1;

use self::v1::BookingCancelledV1;
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "BookingCancelled", version = 2, previous = BookingCancelledV1)]
pub struct BookingCancelled {
    pub seat: String,
    pub fan: String,
    /// The price paid at the booking, in cents, taken from the state.
    pub refund_cents: u64,
}

/// The step from version 1: whole euros become cents.
impl From<BookingCancelledV1> for BookingCancelled {
    fn from(v1: BookingCancelledV1) -> Self {
        Self {
            seat: v1.seat,
            fan: v1.fan,
            refund_cents: u64::from(v1.refund) * 100,
        }
    }
}

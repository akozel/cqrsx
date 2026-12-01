//! Fact: a booking has been given back and the seat is free again. The
//! [reactions](crate::concert::application::reactions) of the concert plan the task that records
//! the cancellation in the fan's ledger, and the task commits with this event.
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "BookingCancelled", version = "1.0")]
pub struct BookingCancelled {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    /// The price paid at the booking, taken from history.
    pub refund: u32,
}

//! The first version of the fact: the price in whole euros.
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::Deserialize;
use uuid::Uuid;

/// A seat as release 1 stored it. Stored events never change: this struct is only read, and
/// [`SeatBooked`](super::SeatBooked) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Event)]
#[event(name = "SeatBooked", version = 1)]
pub struct SeatBookedV1 {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub fan_name: String,
    pub booking_id: Uuid,
    /// The price paid, in whole euros.
    pub price: u32,
}

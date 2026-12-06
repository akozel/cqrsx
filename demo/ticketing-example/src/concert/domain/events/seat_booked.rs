//! Fact: a seat has been sold. The [reactions](crate::concert::application::reactions) of the
//! concert plan the task that records the ticket in the fan's ledger, and the task commits with
//! this event.
pub mod v1;

use self::v1::SeatBookedV1;
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
pub struct SeatBooked {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub fan_name: String,
    pub booking_id: Uuid,
    /// The price paid, in cents: a fact, so a later change of the price list never rewrites
    /// history.
    pub price_cents: u64,
}

/// The step from version 1: whole euros become cents.
impl From<SeatBookedV1> for SeatBooked {
    fn from(v1: SeatBookedV1) -> Self {
        Self {
            seat: v1.seat,
            fan_id: v1.fan_id,
            fan_name: v1.fan_name,
            booking_id: v1.booking_id,
            price_cents: u64::from(v1.price) * 100,
        }
    }
}

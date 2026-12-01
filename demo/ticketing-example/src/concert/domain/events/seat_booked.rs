//! Fact: a seat has been sold. The [reactions](crate::concert::application::reactions) of the
//! concert plan the task that records the ticket in the fan's ledger, and the task commits with
//! this event.
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "SeatBooked", version = "1.0")]
pub struct SeatBooked {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub fan_name: String,
    pub booking_id: Uuid,
    /// The price paid: a fact, so a later change of the price list never rewrites history.
    pub price: u32,
}

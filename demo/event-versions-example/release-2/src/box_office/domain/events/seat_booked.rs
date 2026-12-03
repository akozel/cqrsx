//! Fact: a seat has been sold. The reactions of the concert plan the task that sends the receipt.
pub mod v1;

use self::v1::SeatBookedV1;
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
pub struct SeatBooked {
    pub seat: String,
    pub fan: String,
    /// The price paid, in cents: a fact, so a later change of the price list never rewrites
    /// history.
    pub price_cents: u64,
}

/// The step from version 1: whole euros become cents.
impl From<SeatBookedV1> for SeatBooked {
    fn from(v1: SeatBookedV1) -> Self {
        Self {
            seat: v1.seat,
            fan: v1.fan,
            price_cents: u64::from(v1.price) * 100,
        }
    }
}

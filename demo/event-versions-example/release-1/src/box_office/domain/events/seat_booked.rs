//! Fact: a seat has been sold. The reactions of the concert plan the task that sends the receipt.
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "SeatBooked", version = 1)]
pub struct SeatBooked {
    pub seat: String,
    pub fan: String,
    /// The price paid, in whole euros: a fact, so a later change of the price list never rewrites
    /// history.
    pub price: u32,
}

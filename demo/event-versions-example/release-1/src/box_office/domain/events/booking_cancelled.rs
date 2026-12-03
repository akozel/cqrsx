//! Fact: a booking has been given back and the seat is free again.
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "BookingCancelled", version = 1)]
pub struct BookingCancelled {
    pub seat: String,
    pub fan: String,
    /// The price paid at the booking, in whole euros, taken from the state.
    pub refund: u32,
}

//! The facts about one concert, one module per event. The journal keeps the `#[event(name,
//! version)]` of each fact as its type and version, and `#[derive(Events)]` finds them per variant.
pub mod booking_cancelled;
pub mod concert_announced;
pub mod seat_booked;

pub use booking_cancelled::BookingCancelled;
pub use concert_announced::ConcertAnnounced;
pub use seat_booked::SeatBooked;

use cqrsx_core::domain::event::Events;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
#[serde(tag = "type")]
pub enum ConcertEvent {
    ConcertAnnounced(ConcertAnnounced),
    SeatBooked(SeatBooked),
    BookingCancelled(BookingCancelled),
}

//! Fact: a ticket is in the fan's ledger. The [reactions](crate::fan::application::reactions) of
//! the ledger plan the e-mail of the ticket, and the task commits with this event.
use crate::shared::domain::{ConcertId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "TicketRecorded", version = "1.0")]
pub struct TicketRecorded {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub price: u32,
}

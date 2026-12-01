//! Fact: a ticket in the fan's ledger is cancelled. The
//! [reactions](crate::fan::application::reactions) of the ledger plan the refund, and the task
//! commits with this event.
use crate::shared::domain::{ConcertId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "TicketCancelled", version = "1.0")]
pub struct TicketCancelled {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    pub refund: u32,
}

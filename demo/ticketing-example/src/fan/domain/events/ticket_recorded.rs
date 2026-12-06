//! Fact: a ticket is in the fan's ledger. The [reactions](crate::fan::application::reactions) of
//! the ledger plan the e-mail of the ticket, and the task commits with this event.
pub mod v1;

use self::v1::TicketRecordedV1;
use crate::shared::domain::{ConcertId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "TicketRecorded", version = 2, previous = TicketRecordedV1)]
pub struct TicketRecorded {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    /// The price paid, in cents.
    pub price_cents: u64,
}

/// The step from version 1: whole euros become cents.
impl From<TicketRecordedV1> for TicketRecorded {
    fn from(v1: TicketRecordedV1) -> Self {
        Self {
            booking_id: v1.booking_id,
            concert_id: v1.concert_id,
            seat: v1.seat,
            price_cents: u64::from(v1.price) * 100,
        }
    }
}

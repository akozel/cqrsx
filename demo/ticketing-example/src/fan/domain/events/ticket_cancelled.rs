//! Fact: a ticket in the fan's ledger is cancelled. The
//! [reactions](crate::fan::application::reactions) of the ledger plan the refund, and the task
//! commits with this event.
pub mod v1;

use self::v1::TicketCancelledV1;
use crate::shared::domain::{ConcertId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "TicketCancelled", version = 2, previous = TicketCancelledV1)]
pub struct TicketCancelled {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    /// The refund, in cents.
    pub refund_cents: u64,
}

/// The step from version 1: whole euros become cents.
impl From<TicketCancelledV1> for TicketCancelled {
    fn from(v1: TicketCancelledV1) -> Self {
        Self {
            booking_id: v1.booking_id,
            cancellation_id: v1.cancellation_id,
            concert_id: v1.concert_id,
            seat: v1.seat,
            refund_cents: u64::from(v1.refund) * 100,
        }
    }
}

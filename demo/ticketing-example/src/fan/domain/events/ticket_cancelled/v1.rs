//! The first version of the fact: the refund in whole euros.
use crate::shared::domain::{ConcertId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::Deserialize;
use uuid::Uuid;

/// A cancelled ticket as release 1 stored it. Stored events never change: this struct is only
/// read, and [`TicketCancelled`](super::TicketCancelled) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Event)]
#[event(name = "TicketCancelled", version = 1)]
pub struct TicketCancelledV1 {
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    /// The refund, in whole euros.
    pub refund: u32,
}

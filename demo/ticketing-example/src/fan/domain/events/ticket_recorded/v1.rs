//! The first version of the fact: the price in whole euros.
use crate::shared::domain::{ConcertId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::Deserialize;
use uuid::Uuid;

/// A ticket as release 1 stored it. Stored events never change: this struct is only read, and
/// [`TicketRecorded`](super::TicketRecorded) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Event)]
#[event(name = "TicketRecorded", version = 1)]
pub struct TicketRecordedV1 {
    pub booking_id: Uuid,
    pub concert_id: ConcertId,
    pub seat: SeatId,
    /// The price paid, in whole euros.
    pub price: u32,
}

//! The first version of the fact: the refund in whole euros.
use crate::shared::domain::{FanId, venue::SeatId};
use cqrsx_core::domain::event::Event;
use serde::Deserialize;
use uuid::Uuid;

/// A cancellation as release 1 stored it. Stored events never change: this struct is only read,
/// and [`BookingCancelled`](super::BookingCancelled) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Event)]
#[event(name = "BookingCancelled", version = 1)]
pub struct BookingCancelledV1 {
    pub seat: SeatId,
    pub fan_id: FanId,
    pub booking_id: Uuid,
    pub cancellation_id: Uuid,
    /// The price paid at the booking, taken from history, in whole euros.
    pub refund: u32,
}

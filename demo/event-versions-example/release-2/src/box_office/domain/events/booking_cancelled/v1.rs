//! The first version of the fact: the refund in whole euros.
use cqrsx_core::domain::event::Event;
use serde::Deserialize;

/// A cancellation as release 1 stored it. Stored events never change: this struct is only read,
/// and [`BookingCancelled`](super::BookingCancelled) is the step from it.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Event)]
#[event(name = "BookingCancelled", version = 1)]
pub struct BookingCancelledV1 {
    pub seat: String,
    pub fan: String,
    /// The price paid at the booking, in whole euros.
    pub refund: u32,
}

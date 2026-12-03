//! Fact: a concert is open for booking.
use cqrsx_core::domain::event::Event;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Event)]
#[event(name = "ConcertAnnounced", version = 1)]
pub struct ConcertAnnounced {
    pub title: String,
}

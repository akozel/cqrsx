//! The facts in one fan's ledger, one module per event.
pub mod ticket_cancelled;
pub mod ticket_recorded;

pub use ticket_cancelled::TicketCancelled;
pub use ticket_recorded::TicketRecorded;

use cqrsx_core::domain::event::Events;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
#[serde(tag = "type")]
pub enum FanEvent {
    TicketRecorded(TicketRecorded),
    TicketCancelled(TicketCancelled),
}

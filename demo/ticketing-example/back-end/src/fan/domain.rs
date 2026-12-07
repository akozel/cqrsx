//! The `Fan` aggregate: a fan's ticket ledger, one stream of events per fan. Only task handlers
//! command it, never the HTTP API: a ticket enters the ledger because the box office sold it.
pub mod aggregate;
pub mod commands;
pub mod error;
pub mod events;

pub use aggregate::{Fan, Ticket, TicketState};
pub use commands::FanCommand;
pub use error::FanError;
pub use events::FanEvent;

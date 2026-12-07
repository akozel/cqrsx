//! The `Concert` aggregate: one concert is one stream of events, the source of truth for its seats
//! and for every rule of the box office.
pub mod aggregate;
pub mod commands;
pub mod error;
pub mod events;
#[cfg(test)]
pub mod test_support;

pub use aggregate::{Booking, Concert, ConcertRules};
pub use commands::ConcertCommand;
pub use error::ConcertError;
pub use events::ConcertEvent;

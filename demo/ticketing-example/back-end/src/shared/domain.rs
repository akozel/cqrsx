//! The words both aggregates speak: who and which concert ([`ids`]), which seat and at what price
//! ([`venue`]).
pub mod ids;
pub mod venue;

pub use ids::{ConcertId, FanId};

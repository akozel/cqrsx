//! The facts about one concert, one module per event. The journal keeps the `#[event(name,
//! version)]` of each fact as its type and version, and `#[derive(Events)]` finds them per variant.
pub mod booking_cancelled;
pub mod concert_announced;
pub mod seat_booked;

pub use booking_cancelled::BookingCancelled;
pub use concert_announced::ConcertAnnounced;
pub use seat_booked::SeatBooked;

use cqrsx_core::domain::event::Events;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
#[serde(tag = "type")]
pub enum ConcertEvent {
    ConcertAnnounced(ConcertAnnounced),
    SeatBooked(SeatBooked),
    BookingCancelled(BookingCancelled),
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::testing::stored::{assert_every_format_has_a_sample, stored_event};

    /// The JSON of each stored format, as the journal holds it.
    const CONCERT_ANNOUNCED_V1: &str = r#"{"title":"Radiohead"}"#;
    const SEAT_BOOKED_V1: &str = r#"{"seat":"B4","fan":"fox","price":80}"#;
    const BOOKING_CANCELLED_V1: &str = r#"{"seat":"B4","fan":"fox","refund":80}"#;
    const SEAT_BOOKED_V2: &str = r#"{"seat":"B4","fan":"fox","price_cents":8000}"#;
    const BOOKING_CANCELLED_V2: &str = r#"{"seat":"B4","fan":"fox","refund_cents":8000}"#;

    #[test]
    fn every_stored_format_of_a_concert_has_a_sample() {
        assert_every_format_has_a_sample::<ConcertEvent>(&[
            ("ConcertAnnounced", 1, CONCERT_ANNOUNCED_V1),
            ("SeatBooked", 1, SEAT_BOOKED_V1),
            ("SeatBooked", 2, SEAT_BOOKED_V2),
            ("BookingCancelled", 1, BOOKING_CANCELLED_V1),
            ("BookingCancelled", 2, BOOKING_CANCELLED_V2),
        ]);
    }

    #[test]
    fn a_booking_of_the_old_release_reads_as_the_same_booking_in_cents() {
        assert_eq!(
            stored_event::<ConcertEvent>("SeatBooked", 1, SEAT_BOOKED_V1).unwrap(),
            stored_event::<ConcertEvent>("SeatBooked", 2, SEAT_BOOKED_V2).unwrap(),
        );
        assert_eq!(
            stored_event::<ConcertEvent>("BookingCancelled", 1, BOOKING_CANCELLED_V1).unwrap(),
            stored_event::<ConcertEvent>("BookingCancelled", 2, BOOKING_CANCELLED_V2).unwrap(),
        );
    }
}

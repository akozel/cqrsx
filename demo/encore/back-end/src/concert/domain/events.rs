//! Facts about one concert, one module per event. The journal stores the JSON of the event's struct, with no
//! enum tag; `event_type` and `event_version` are columns of the `events` table, the `#[event(name, version)]` of each
//! fact, and `#[derive(Events)]` dispatches them per variant. The `#[serde(tag = "type")]` of the enum is its own
//! serde form, the one the API answers in.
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

/// Wire contract of the stored events: `events.payload` keeps exactly these JSON documents, the JSON of the event's
/// struct without the tag of the enum, and the sidecar reads them. The literals must never change; the types may.
#[cfg(test)]
mod wire_format_tests {
    use super::*;
    use cqrsx_core::testing::stored::{assert_every_format_has_a_sample, stored_event};
    use serde_json::Value;

    const SAMPLES: [(&str, i32, &str); 3] = [
        (
            "ConcertAnnounced",
            1,
            r#"{"artist":"Radiohead","city":"Tbilisi","date":"2026-11-21","capacity":40}"#,
        ),
        (
            "SeatBooked",
            1,
            r#"{"seat":"B4","zone":"standard","price":80,"fan_id":"fox","fan_name":"Fox","booking_id":"00000000-0000-0000-0000-000000000001"}"#,
        ),
        (
            "BookingCancelled",
            1,
            r#"{"seat":"B4","fan_id":"fox","booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","refund":80}"#,
        ),
    ];

    #[test]
    fn every_format_of_the_concert_events_has_a_sample() {
        assert_every_format_has_a_sample::<ConcertEvent>(&SAMPLES);
    }

    #[test]
    fn concert_events_are_written_as_their_samples() {
        for (event_type, event_version, payload) in SAMPLES {
            let event = stored_event::<ConcertEvent>(event_type, event_version, payload).unwrap();
            let written: Value = serde_json::from_str(&event.encode().unwrap()).unwrap();
            assert_eq!(written, serde_json::from_str::<Value>(payload).unwrap(), "{event_type}");
            assert_eq!((event.event_type(), event.event_version()), (event_type, event_version));
        }
    }
}

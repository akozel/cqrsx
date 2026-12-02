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
    use cqrsx_core::domain::event::{EventFormat, Events, Stored};
    use serde_json::{Value, json};
    use std::collections::HashMap;
    use uuid::Uuid;

    /// What the journal does with a stored event: reads the document under its format and writes it back.
    fn round_trip(document: Value, event_type: &str) {
        let metadata = HashMap::new();
        let stored = Stored {
            aggregate_id: "aggregate",
            sequence: 1,
            command_id: Uuid::nil().into(),
            correlation_id: Uuid::nil().into(),
            recorded_at: Default::default(),
            metadata: &metadata,
        };
        let format = EventFormat {
            event_type,
            event_version: 1,
        };
        let text = document.to_string();
        let event = ConcertEvent::decode(format, &text, &stored).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&event.encode().unwrap()).unwrap(), document);
        assert_eq!(event.event_type(), event_type);
        assert_eq!(event.event_version(), 1);
    }

    #[test]
    fn concert_events_keep_their_stored_json() {
        round_trip(
            json!({ "artist": "Radiohead", "city": "Tbilisi", "date": "2026-11-21", "capacity": 40 }),
            "ConcertAnnounced",
        );
        round_trip(
            json!({ "seat": "B4", "zone": "standard", "price": 80, "fan_id": "fox", "fan_name": "Fox",
                    "booking_id": "00000000-0000-0000-0000-000000000001" }),
            "SeatBooked",
        );
        round_trip(
            json!({ "seat": "B4", "fan_id": "fox",
                    "booking_id": "00000000-0000-0000-0000-000000000001",
                    "cancellation_id": "00000000-0000-0000-0000-000000000002", "refund": 80 }),
            "BookingCancelled",
        );
    }
}

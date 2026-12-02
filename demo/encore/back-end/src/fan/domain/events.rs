//! Facts in one fan's ticket ledger, one module per event. The journal stores the JSON of the event's struct, as for the
//! `Concert` events, with the `#[event(name, version)]` of each fact in the columns `event_type` and `event_version`;
//! the `#[serde(tag = "type")]` of the enum is its own serde form for the API.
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

/// Wire contract of the stored events (see `concert::events`): the literals must never change.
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
        let event = FanEvent::decode(format, &text, &stored).unwrap();
        assert_eq!(serde_json::from_str::<Value>(&event.encode().unwrap()).unwrap(), document);
        assert_eq!(event.event_type(), event_type);
        assert_eq!(event.event_version(), 1);
    }

    #[test]
    fn fan_events_keep_their_stored_json() {
        round_trip(
            json!({ "booking_id": "00000000-0000-0000-0000-000000000001",
                    "concert_id": "radiohead-2026-11-21", "seat": "B4", "zone": "standard", "price": 80, "fan_name": "Fox" }),
            "TicketRecorded",
        );
        round_trip(
            json!({ "booking_id": "00000000-0000-0000-0000-000000000001",
                    "cancellation_id": "00000000-0000-0000-0000-000000000002", "concert_id": "radiohead-2026-11-21",
                    "seat": "B4", "refund": 80 }),
            "TicketCancelled",
        );
    }
}

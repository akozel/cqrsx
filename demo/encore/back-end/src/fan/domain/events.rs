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
    use cqrsx_core::testing::stored::{assert_every_format_has_a_sample, stored_event};
    use serde_json::Value;

    const SAMPLES: [(&str, i32, &str); 2] = [
        (
            "TicketRecorded",
            1,
            r#"{"booking_id":"00000000-0000-0000-0000-000000000001","concert_id":"radiohead-2026-11-21","seat":"B4","zone":"standard","price":80,"fan_name":"Fox"}"#,
        ),
        (
            "TicketCancelled",
            1,
            r#"{"booking_id":"00000000-0000-0000-0000-000000000001","cancellation_id":"00000000-0000-0000-0000-000000000002","concert_id":"radiohead-2026-11-21","seat":"B4","refund":80}"#,
        ),
    ];

    #[test]
    fn every_format_of_the_fan_events_has_a_sample() {
        assert_every_format_has_a_sample::<FanEvent>(&SAMPLES);
    }

    #[test]
    fn fan_events_are_written_as_their_samples() {
        for (event_type, event_version, payload) in SAMPLES {
            let event = stored_event::<FanEvent>(event_type, event_version, payload).unwrap();
            let written: Value = serde_json::from_str(&event.encode().unwrap()).unwrap();
            assert_eq!(written, serde_json::from_str::<Value>(payload).unwrap(), "{event_type}");
            assert_eq!((event.event_type(), event.event_version()), (event_type, event_version));
        }
    }
}

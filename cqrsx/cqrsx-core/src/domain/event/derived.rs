//! What the expansions of `#[derive(Event)]` and `#[derive(Events)]` call; not an API.
use super::{DecodeError, Event, EventFormat, payload_error};
use serde::{Serialize, de::DeserializeOwned};

/// The payload of the type's own format.
pub fn decode_payload<E: Event + DeserializeOwned>(payload: &str) -> Result<E, DecodeError> {
    let own = EventFormat {
        event_type: E::TYPE,
        event_version: E::VERSION,
    };
    serde_json::from_str(payload).map_err(|source| payload_error(own, source))
}

/// The JSON of one event type.
pub fn encode_payload<E: Serialize>(event: &E) -> Result<String, serde_json::Error> {
    serde_json::to_string(event)
}

/// Whether `formats` holds `format`.
pub fn reads(formats: &[EventFormat<'static>], format: EventFormat<'_>) -> bool {
    formats.contains(&format)
}

const fn same_text(a: &str, b: &str) -> bool {
    let (mut a, mut b) = (a.as_bytes(), b.as_bytes());
    while let ([first_a, rest_a @ ..], [first_b, rest_b @ ..]) = (a, b) {
        if *first_a != *first_b {
            return false;
        }
        (a, b) = (rest_a, rest_b);
    }
    a.is_empty() && b.is_empty()
}

/// Whether no two formats of `formats` are the same stored name and version.
pub const fn distinct(formats: &[EventFormat<'static>]) -> bool {
    let mut rest = formats;
    while let [first, tail @ ..] = rest {
        let mut others = tail;
        while let [other, more @ ..] = others {
            if first.event_version == other.event_version && same_text(first.event_type, other.event_type) {
                return false;
            }
            others = more;
        }
        rest = tail;
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;

    const fn format(event_type: &'static str, event_version: i32) -> EventFormat<'static> {
        EventFormat {
            event_type,
            event_version,
        }
    }

    #[test]
    fn no_two_formats_share_a_name_and_a_version() {
        assert!(distinct(&[]));
        assert!(distinct(&[format("SeatBooked", 1)]));
        // One name, different versions; one version, different names.
        assert!(distinct(&[format("SeatBooked", 1), format("SeatBooked", 2)]));
        assert!(distinct(&[format("SeatBooked", 1), format("SeatMoved", 1)]));
        // A name that only starts as another one, in both orders.
        assert!(distinct(&[format("Seat", 1), format("SeatBooked", 1)]));
        assert!(distinct(&[format("SeatBooked", 1), format("Seat", 1)]));
        // The same format twice, side by side and with another between.
        assert!(!distinct(&[format("SeatBooked", 1), format("SeatBooked", 1)]));
        assert!(!distinct(&[
            format("SeatBooked", 1),
            format("SeatMoved", 1),
            format("SeatBooked", 1)
        ]));
    }
}

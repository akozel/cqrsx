use crate::journal::serialized_event::{EventFormat, SerializedEvent};
use serde_json::Value;
use std::{
    fmt::{self, Debug, Display, Formatter},
    str::FromStr,
};

/// Brings a stored event of an older version to its current form while the journal is read: the journal keeps every
/// event as it was written, and the upcasters let the present code decode the old ones.
pub trait EventUpcaster: Send + Sync {
    /// Whether this upcaster applies to an event of `format`, judged from its type and version alone.
    fn can_upcast(&self, format: EventFormat<'_>) -> bool;

    /// The event in the form this upcaster produces; called only for an event whose format
    /// [`can_upcast`](Self::can_upcast) accepted. The payload is JSON text: an upcaster that changes it parses it
    /// (`serde_json::from_str`) and writes it back; an event whose payload it cannot read it returns unchanged, and
    /// the decoding of that payload then fails.
    fn upcast(&self, event: SerializedEvent) -> SerializedEvent;
}

/// The change a [`NumericVersionUpcaster`] makes to the payload of an event it upcasts: the payload is parsed into a
/// tree for it, and only for the events the upcaster applies to.
pub type EventPayloadTransform = dyn Fn(Value) -> Value + Send + Sync;

/// Numeric event version used by `NumericVersionUpcaster`, rather than SemVer.
///
/// Missing minor/patch components default to zero; components after the third are
/// ignored. The first three components must be unsigned integers. Prerelease and
/// build suffixes in those components are unsupported. Persisted versions are unchanged.
///
/// Versions compare component by component, major first: an upcaster applies to the events whose version is
/// lower than its own, so an upcaster of v0.2.3 upcasts an event of v0.2.2 and leaves one of v0.2.3 as it is.
#[derive(Debug, PartialOrd, PartialEq, Eq)]
pub struct NumericVersion {
    major: u32,
    minor: u32,
    patch: u32,
}

impl Display for NumericVersion {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

impl FromStr for NumericVersion {
    type Err = NumericVersionError;

    fn from_str(version: &str) -> Result<Self, Self::Err> {
        // At most the first three components are parsed; the rest of the string stays unread.
        let mut components = version
            .splitn(4, '.')
            .map(|component| component.parse::<u32>().map_err(|_| NumericVersionError));
        // `splitn` yields a first component even for an empty string, and an empty one does not parse.
        let major = components.next().unwrap_or(Err(NumericVersionError))?;
        let minor = components.next().unwrap_or(Ok(0))?;
        let patch = components.next().unwrap_or(Ok(0))?;
        Ok(Self { major, minor, patch })
    }
}

/// The first three numeric version components could not be parsed.
#[derive(Debug, PartialOrd, PartialEq, Eq)]
pub struct NumericVersionError;

/// Upcasts the events of one type whose version is below its target version: their payload goes through the
/// transform, and their version becomes the target, written as [`try_new`](Self::try_new) was given it (so `"2"`
/// stays `"2"` and matches an `Events::event_version` of `"2"`). Events of other types, of the target version or
/// above, and events whose version is not numeric pass unchanged.
///
/// ```
/// use chrono::DateTime;
/// use cqrsx_core::domain::command::CommandId;
/// use cqrsx_core::journal::serialized_event::SerializedEvent;
/// use cqrsx_core::journal::upcaster::{EventUpcaster, NumericVersionUpcaster};
/// use serde_json::{Value, json};
///
/// // Version 2 of `deposited` names its currency; the deposits of version 1 were all in euros.
/// let upcaster = NumericVersionUpcaster::try_new(
///     "deposited",
///     "2",
///     Box::new(|mut payload: Value| {
///         payload["currency"] = json!("EUR");
///         payload
///     }),
/// )
/// .unwrap();
///
/// let command_id = CommandId::generate();
/// let stored = |event_type: &str, event_version: &str, payload: Value| SerializedEvent {
///     aggregate_id: "account-7".to_string(),
///     sequence: 3,
///     aggregate_type: "account".to_string(),
///     event_type: event_type.to_string(),
///     event_version: event_version.to_string(),
///     command_id,
///     correlation_id: command_id,
///     recorded_at: DateTime::UNIX_EPOCH,
///     payload: payload.to_string(),
///     metadata: "{}".to_string(),
/// };
///
/// let old = stored("deposited", "1.4", json!({ "amount": 5 }));
/// assert!(upcaster.can_upcast(old.format()));
/// assert_eq!(upcaster.upcast(old), stored("deposited", "2", json!({ "amount": 5, "currency": "EUR" })));
///
/// assert!(!upcaster.can_upcast(stored("deposited", "2", json!({})).format()));
/// assert!(!upcaster.can_upcast(stored("withdrawn", "1", json!({})).format()));
/// ```
pub struct NumericVersionUpcaster {
    event_type: String,
    target_version: NumericVersion,
    /// The target version as given: what an upcast event carries, so that it decodes against `Events::event_version`.
    written_version: String,
    transform: Box<EventPayloadTransform>,
}

// By hand: the transform is a closure.
impl Debug for NumericVersionUpcaster {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("NumericVersionUpcaster")
            .field("event_type", &self.event_type)
            .field("target_version", &self.target_version)
            .finish_non_exhaustive()
    }
}

impl NumericVersionUpcaster {
    /// Upcasts the events of `event_type` older than `target_version` with `transform`; a `target_version` that is not
    /// a numeric version (see [`NumericVersion`]) is refused.
    pub fn try_new(
        event_type: &str,
        target_version: &str,
        transform: Box<EventPayloadTransform>,
    ) -> Result<Self, NumericVersionError> {
        Ok(Self {
            event_type: event_type.to_string(),
            target_version: NumericVersion::from_str(target_version)?,
            written_version: target_version.to_string(),
            transform,
        })
    }
}

impl EventUpcaster for NumericVersionUpcaster {
    fn can_upcast(&self, format: EventFormat<'_>) -> bool {
        format.event_type == self.event_type
            && NumericVersion::from_str(format.event_version).is_ok_and(|version| version < self.target_version)
    }

    /// A payload that is not JSON is left as it is, with its version: its decoding fails as it would without the
    /// upcaster.
    fn upcast(&self, mut event: SerializedEvent) -> SerializedEvent {
        let Ok(payload) = serde_json::from_str::<Value>(&event.payload) else {
            return event;
        };
        event.payload = (self.transform)(payload).to_string();
        event.event_version.clone_from(&self.written_version);
        event
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::command::CommandId;
    use chrono::DateTime;
    use serde_json::json;

    /// `text` read as a version and written back, or the refusal.
    fn read(text: &str) -> Result<String, NumericVersionError> {
        text.parse::<NumericVersion>().map(|version| version.to_string())
    }

    /// An upcaster of `PriceChanged` to 1.4.2, whose prices became an amount with a currency.
    fn to_1_4_2() -> NumericVersionUpcaster {
        NumericVersionUpcaster::try_new(
            "PriceChanged",
            "1.4.2",
            Box::new(|price| json!({ "amount": price, "currency": "EUR" })),
        )
        .unwrap()
    }

    #[test]
    fn missing_components_read_as_zero_and_components_after_the_third_are_ignored() {
        for (text, version) in [
            ("7", "7.0.0"),
            ("7.1", "7.1.0"),
            ("7.1.9", "7.1.9"),
            ("0.10.0", "0.10.0"),
            ("7.1.9.12", "7.1.9"),
            ("7.1.9.rc1", "7.1.9"),
        ] {
            assert_eq!(read(text), Ok(version.to_owned()), "{text}");
        }
    }

    #[test]
    fn a_first_three_component_that_is_not_an_unsigned_number_is_refused() {
        for text in ["", "v1", "-1", "1.", "1..2", "1.2.", "1.x", "1.2.three", "1.2.3-beta"] {
            assert_eq!(read(text), Err(NumericVersionError), "{text:?}");
        }
    }

    #[test]
    fn only_the_older_versions_of_its_own_event_type_are_upcast() {
        let upcaster = to_1_4_2();
        let applies = |event_type, event_version| {
            upcaster.can_upcast(EventFormat {
                event_type,
                event_version,
            })
        };
        // Major first, then minor, then patch: 0.9.30 is older than 1.4.2 whatever its later components.
        for older in ["0.9.30", "1", "1.3.99", "1.4.1"] {
            assert!(applies("PriceChanged", older), "{older} is older");
        }
        for not_older in ["1.4.2", "1.4.2.7", "1.4.3", "1.5", "2"] {
            assert!(!applies("PriceChanged", not_older), "{not_older} is not older");
        }
        assert!(!applies("PriceRemoved", "0.1"), "another event type");
        assert!(!applies("PriceChanged", "beta"), "a version that does not read");
        assert_eq!(
            format!("{upcaster:?}"),
            r#"NumericVersionUpcaster { event_type: "PriceChanged", target_version: NumericVersion { major: 1, minor: 4, patch: 2 }, .. }"#
        );
    }

    #[test]
    fn an_upcaster_refuses_a_target_that_is_not_a_version() {
        for target in ["", "1.", "next"] {
            assert!(
                matches!(
                    NumericVersionUpcaster::try_new("PriceChanged", target, Box::new(|payload| payload)),
                    Err(NumericVersionError)
                ),
                "{target:?}"
            );
        }
    }

    #[test]
    fn the_target_version_is_written_as_it_was_given() {
        for target in ["2", "2.0", "2.0.0", "2.0.0.1"] {
            let upcaster = NumericVersionUpcaster::try_new("PriceChanged", target, Box::new(|payload| payload)).unwrap();
            let event = SerializedEvent {
                aggregate_id: "item-7".to_owned(),
                sequence: 1,
                aggregate_type: "item".to_owned(),
                event_type: "PriceChanged".to_owned(),
                event_version: "1".to_owned(),
                command_id: CommandId::generate(),
                correlation_id: CommandId::generate(),
                recorded_at: DateTime::UNIX_EPOCH,
                payload: "1250".to_owned(),
                metadata: "{}".to_owned(),
            };
            assert_eq!(upcaster.upcast(event).event_version, target);
        }
    }

    #[test]
    fn an_upcast_rewrites_the_payload_and_the_version_and_keeps_every_other_field() {
        let event = SerializedEvent {
            aggregate_id: "item-7".to_owned(),
            sequence: 3,
            aggregate_type: "item".to_owned(),
            event_type: "PriceChanged".to_owned(),
            event_version: "1.2".to_owned(),
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: DateTime::UNIX_EPOCH,
            payload: "1250".to_owned(),
            metadata: r#"{"source":"import"}"#.to_owned(),
        };
        let upcast = to_1_4_2().upcast(event.clone());
        assert_eq!(
            serde_json::from_str::<Value>(&upcast.payload).unwrap(),
            json!({ "amount": 1250, "currency": "EUR" })
        );
        let expected = SerializedEvent {
            event_version: "1.4.2".to_owned(),
            payload: upcast.payload.clone(),
            ..event
        };
        assert_eq!(upcast, expected);
    }

    #[test]
    fn a_payload_that_is_not_json_is_left_as_it_was_with_its_version() {
        let event = SerializedEvent {
            aggregate_id: "item-7".to_owned(),
            sequence: 3,
            aggregate_type: "item".to_owned(),
            event_type: "PriceChanged".to_owned(),
            event_version: "1.2".to_owned(),
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: DateTime::UNIX_EPOCH,
            payload: "{not json".to_owned(),
            metadata: "{}".to_owned(),
        };
        assert_eq!(to_1_4_2().upcast(event.clone()), event);
    }
}

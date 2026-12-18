use crate::{
    domain::{
        aggregate::Aggregate,
        command::CommandId,
        event::{DecodeError, EventEnvelope, EventFormat, Events, Stored},
    },
    journal::{PersistenceError, decode_stored},
    unwinding::{self, Panicked},
};
use chrono::{DateTime, Utc};
use std::{collections::HashMap, convert::TryFrom};

/// An event as an event repository stores it: the payload and the application's metadata as JSON text, beside the
/// fields the core reads without decoding them. The text goes to the store and comes back as it is: serde writes it
/// straight from the typed event and reads it straight into one, without a `serde_json::Value` in between.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SerializedEvent {
    /// The id of the aggregate the event belongs to.
    pub aggregate_id: String,
    /// The event's place in its aggregate's history: 1 for the first event, without gaps.
    pub sequence: usize,
    /// `Aggregate::TYPE` of that aggregate.
    pub aggregate_type: String,
    /// `Events::event_type` of the payload.
    pub event_type: String,
    /// `Events::event_version` of the payload.
    pub event_version: i32,
    /// The id of the command that committed the event.
    pub command_id: CommandId,
    /// The id of the first command of the chain the command belongs to.
    pub correlation_id: CommandId,
    /// When the attempt that committed the event wrote it, in whole microseconds.
    pub recorded_at: DateTime<Utc>,
    /// The event itself, as JSON text. Only JSON decodes, and PostgreSQL refuses to store other text.
    pub payload: String,
    /// The application's metadata: a JSON object of string values, as text (JSON only, as `payload`).
    pub metadata: String,
}

impl SerializedEvent {
    /// The type and the version of this event.
    pub fn format(&self) -> EventFormat<'_> {
        EventFormat {
            event_type: &self.event_type,
            event_version: self.event_version,
        }
    }

    fn validate_aggregate_type<A: Aggregate>(&self) -> Result<(), PersistenceError> {
        if self.aggregate_type != A::TYPE {
            return Err(PersistenceError::Deserialization(EnvelopeMismatch::AggregateType.into()));
        }
        Ok(())
    }

    pub(crate) fn decode<A: Aggregate>(self) -> Result<EventEnvelope<A>, PersistenceError> {
        self.try_into()
    }
}

pub(crate) fn serialize_events<A: Aggregate>(events: &[EventEnvelope<A>]) -> Result<Vec<SerializedEvent>, PersistenceError> {
    events.iter().map(SerializedEvent::try_from).collect()
}

pub(crate) fn deserialize_events<A: Aggregate>(events: Vec<SerializedEvent>) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
    events.into_iter().map(SerializedEvent::decode).collect()
}

impl<A: Aggregate> TryFrom<&EventEnvelope<A>> for SerializedEvent {
    type Error = PersistenceError;

    fn try_from(event: &EventEnvelope<A>) -> Result<Self, Self::Error> {
        let event_version = event.payload.event_version();
        if event_version <= 0 {
            return Err(PersistenceError::Unexpected(
                VersionNotPositive {
                    event_type: event.payload.event_type(),
                    event_version,
                }
                .into(),
            ));
        }
        let own = EventFormat {
            event_type: event.payload.event_type(),
            event_version,
        };
        if !A::Event::FORMATS.is_empty() && !A::Event::FORMATS.contains(&own) {
            return Err(PersistenceError::Unexpected(
                FormatNotListed {
                    event_type: own.event_type,
                    event_version,
                }
                .into(),
            ));
        }
        Ok(Self {
            aggregate_id: event.aggregate_id.clone(),
            sequence: event.sequence,
            aggregate_type: A::TYPE.to_string(),
            event_type: event.payload.event_type().to_string(),
            event_version,
            command_id: event.command_id,
            correlation_id: event.correlation_id,
            recorded_at: event.recorded_at,
            payload: event.payload.encode()?,
            metadata: serde_json::to_string(&event.metadata)?,
        })
    }
}

/// The typed envelope of a stored event: its aggregate type must be `A`'s, and its payload and metadata must decode.
/// The payload decodes through `Events::decode` of the aggregate's events: the one place where a stored event becomes
/// a typed one.
impl<A: Aggregate> TryFrom<SerializedEvent> for EventEnvelope<A> {
    type Error = PersistenceError;

    fn try_from(event: SerializedEvent) -> Result<Self, Self::Error> {
        event.validate_aggregate_type::<A>()?;
        // The metadata first: a step may read them.
        let metadata: HashMap<String, String> = decode_stored(&event.metadata)?;
        let stored = Stored {
            aggregate_id: &event.aggregate_id,
            sequence: event.sequence,
            command_id: event.command_id,
            correlation_id: event.correlation_id,
            recorded_at: event.recorded_at,
            metadata: &metadata,
        };
        let payload = decode_event::<A::Event>(event.format(), &event.payload, &stored)
            .map_err(|error| PersistenceError::Deserialization(Box::new(error)))?;
        Ok(Self {
            aggregate_id: event.aggregate_id,
            sequence: event.sequence,
            command_id: event.command_id,
            correlation_id: event.correlation_id,
            recorded_at: event.recorded_at,
            payload,
            metadata,
        })
    }
}

/// The event stored as `format`, in the form of the code. A decoding written by hand that reads a format which is
/// neither the event's own nor listed in `FORMATS` is refused: a snapshot would not know of the format.
pub(crate) fn decode_event<E: Events>(format: EventFormat<'_>, payload: &str, stored: &Stored<'_>) -> Result<E, DecodeError> {
    let event = unwinding::catch_unwind_sync(|| E::decode(format, payload, stored)).unwrap_or_else(|Panicked| {
        Err(DecodeError::Panicked {
            event_type: format.event_type.to_owned(),
            event_version: format.event_version,
        })
    })?;
    let own = EventFormat {
        event_type: event.event_type(),
        event_version: event.event_version(),
    };
    if own != format && !E::FORMATS.contains(&format) {
        return Err(DecodeError::Unlisted {
            event_type: format.event_type.to_owned(),
            event_version: format.event_version,
        });
    }
    Ok(event)
}

/// An event whose version is not positive never becomes a stored event: the journal in memory refuses what the
/// `CHECK` of the `events` table would.
#[derive(Debug, thiserror::Error)]
#[error("the version of event `{event_type}` must be positive, found {event_version}")]
struct VersionNotPositive {
    event_type: &'static str,
    event_version: i32,
}

/// An event whose format a non-empty `FORMATS` does not list never becomes a stored event: a snapshot that folds it
/// would be refused by the build that wrote it.
#[derive(Debug, thiserror::Error)]
#[error("the events write the format {event_type} v{event_version} and do not list it in `FORMATS`")]
struct FormatNotListed {
    event_type: &'static str,
    event_version: i32,
}

#[derive(Debug, thiserror::Error)]
enum EnvelopeMismatch {
    #[error("aggregate type does not match the typed envelope")]
    AggregateType,
}

#[cfg(test)]
pub(crate) mod tests {
    pub(crate) fn property_config() -> proptest::test_runner::Config {
        proptest::test_runner::Config {
            cases: 1024,
            failure_persistence: Some(Box::new(proptest::test_runner::FileFailurePersistence::Direct(
                "../target/proptest-regressions.txt",
            ))),
            ..Default::default()
        }
    }

    use super::*;
    use crate::domain::aggregate::tests::*;
    use chrono::SubsecRound;
    use proptest::prelude::*;
    use std::collections::HashMap;

    fn stamped<A: Aggregate>(
        aggregate_id: &str,
        sequence: usize,
        payload: A::Event,
        metadata: HashMap<String, String>,
    ) -> EventEnvelope<A> {
        EventEnvelope {
            aggregate_id: aggregate_id.into(),
            sequence,
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now().trunc_subsecs(6),
            payload,
            metadata,
        }
    }

    proptest! {
        #![proptest_config(property_config())]
        #[test]
        fn property_envelopes_round_trip_all_fields(id in ".{0,30}", sequence in any::<usize>(), delta in any::<i32>(), metadata in prop::collection::hash_map(".{0,12}", ".{0,24}", 0..8)) {
            let envelope = stamped::<Ledger>(&id, sequence, Delta(delta), metadata.clone());
            let serialized = SerializedEvent::try_from(&envelope).unwrap();
            prop_assert_eq!(&serialized.aggregate_id, &id); prop_assert_eq!(serialized.sequence, sequence);
            prop_assert_eq!(&serialized.aggregate_type, Ledger::TYPE);
            prop_assert_eq!(&serialized.event_type, "delta"); prop_assert_eq!(serialized.event_version, 1);
            prop_assert_eq!(&serialized.payload, &delta.to_string());
            prop_assert_eq!(serde_json::from_str::<serde_json::Value>(&serialized.metadata).unwrap(), serde_json::json!(metadata));
            prop_assert_eq!((serialized.command_id, serialized.correlation_id, serialized.recorded_at), (envelope.command_id, envelope.correlation_id, envelope.recorded_at));
            let decoded = EventEnvelope::<Ledger>::try_from(serialized).unwrap();
            prop_assert_eq!(decoded.aggregate_id, id); prop_assert_eq!(decoded.sequence, sequence);
            prop_assert_eq!(decoded.payload, Delta(delta)); prop_assert_eq!(decoded.metadata, metadata);
            prop_assert_eq!((decoded.command_id, decoded.correlation_id, decoded.recorded_at), (envelope.command_id, envelope.correlation_id, envelope.recorded_at));
        }
    }
    #[test]
    fn corrupted_payload_and_metadata_fail_instead_of_defaulting() {
        let original = SerializedEvent::try_from(&stamped::<Ledger>("🦀", 1, Delta(7), HashMap::new())).unwrap();
        for corrupt_metadata in [false, true] {
            let mut event = original.clone();
            if corrupt_metadata {
                event.metadata = r#"{"trace":12}"#.into();
            } else {
                event.payload = r#"{"unknown":true}"#.into();
            }
            assert!(matches!(
                EventEnvelope::<Ledger>::try_from(event),
                Err(PersistenceError::Deserialization(_))
            ));
        }
    }
    /// The text is serde's own, written straight from the event and its metadata.
    #[test]
    fn the_payload_is_the_text_serde_writes_from_the_event() {
        let event = SerializedEvent::try_from(&stamped::<Ledger>("🦀", 1, Delta(7), HashMap::new())).unwrap();
        assert_eq!((event.payload.as_str(), event.metadata.as_str()), ("7", "{}"));
    }
    #[test]
    fn a_payload_or_metadata_that_is_not_json_fails_the_decoding() {
        let original = SerializedEvent::try_from(&stamped::<Ledger>("🦀", 1, Delta(7), HashMap::new())).unwrap();
        for broken_metadata in [false, true] {
            let mut event = original.clone();
            if broken_metadata {
                event.metadata = "{".into();
            } else {
                event.payload = "".into();
            }
            assert!(matches!(
                EventEnvelope::<Ledger>::try_from(event),
                Err(PersistenceError::Deserialization(_))
            ));
        }
    }
    fn valid_envelope() -> SerializedEvent {
        SerializedEvent::try_from(&stamped::<Ledger>(
            "a",
            37,
            Delta(4),
            HashMap::from([("trace".into(), "данные".into())]),
        ))
        .unwrap()
    }
    #[test]
    fn typed_envelope_rejects_foreign_aggregate_before_decoding() {
        let mut event = valid_envelope();
        event.aggregate_type = "foreign".into();
        event.payload = "not json".into();
        let error = EventEnvelope::<Ledger>::try_from(event.clone()).unwrap_err();
        assert!(matches!(error, PersistenceError::Deserialization(_)));
        assert_eq!(error.to_string(), "aggregate type does not match the typed envelope");
        assert!(matches!(
            deserialize_events::<Ledger>(vec![event]),
            Err(PersistenceError::Deserialization(_))
        ));
    }
    #[test]
    fn typed_envelope_rejects_a_different_event_type() {
        let mut event = valid_envelope();
        event.event_type = "foreign".into();
        assert!(matches!(
            EventEnvelope::<Ledger>::try_from(event),
            Err(PersistenceError::Deserialization(_))
        ));
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Versioned(i32);
    impl Events for Versioned {
        fn event_type(&self) -> &'static str {
            "versioned"
        }
        fn event_version(&self) -> i32 {
            self.0
        }
    }
    #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
    struct Versions;
    #[derive(Debug, thiserror::Error)]
    #[error("never rejected")]
    struct NeverRejected;
    impl Aggregate for Versions {
        const TYPE: &'static str = "versions";
        type Id = String;
        type Command = ();
        type Event = Versioned;
        type Rejection = NeverRejected;
        type Rules = ();
        fn apply(&mut self, _: Versioned) {}
    }
    impl crate::domain::command::Decide<Versions> for () {
        fn decide(self, _: &Versions, _: &()) -> Result<Versioned, NeverRejected> {
            Ok(Versioned(1))
        }
    }
    #[test]
    fn an_event_whose_version_is_not_positive_never_becomes_a_stored_event() {
        for version in [0, -1] {
            let envelope = stamped::<Versions>("a", 1, Versioned(version), HashMap::new());
            let error = SerializedEvent::try_from(&envelope).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("the version of event `versioned` must be positive, found {version}")
            );
            assert!(matches!(error, PersistenceError::Unexpected(_)));
        }
        let serialized = SerializedEvent::try_from(&stamped::<Versions>("a", 1, Versioned(1), HashMap::new())).unwrap();
        assert_eq!(serialized.event_version, 1);
    }
    #[test]
    fn typed_envelope_rejects_an_unsupported_version() {
        let mut event = valid_envelope();
        event.event_version = 999;
        assert!(matches!(
            EventEnvelope::<Ledger>::try_from(event.clone()),
            Err(PersistenceError::Deserialization(_))
        ));
        assert!(matches!(
            deserialize_events::<Ledger>(vec![event]),
            Err(PersistenceError::Deserialization(_))
        ));
    }
    proptest! {
        #![proptest_config(property_config())]
        #[test]
        fn property_envelope_identity_corruption_is_rejected(mask in 1u8..8, suffix in ".{0,30}", value in any::<i32>(), foreign_version in any::<i32>().prop_filter("another version than the type's", |version| *version != 1)) {
            let mut event=valid_envelope();event.payload=value.to_string();
            let invalid=format!("unsupported-{suffix}");
            if mask&1!=0 { event.aggregate_type=invalid.clone(); }
            if mask&2!=0 { event.event_type=invalid.clone(); }
            if mask&4!=0 { event.event_version=foreign_version; }
            prop_assert!(matches!(EventEnvelope::<Ledger>::try_from(event),Err(PersistenceError::Deserialization(_))));
        }
    }

    /// An aggregate of the events `$event`, which decides nothing but `$decided`: the tests below read and write its
    /// events.
    macro_rules! test_aggregate {
        ($aggregate:ident, $type:literal, $event:ty, $decided:expr) => {
            #[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
            struct $aggregate;
            impl Aggregate for $aggregate {
                const TYPE: &'static str = $type;
                type Id = String;
                type Command = ();
                type Event = $event;
                type Rejection = NeverRejected;
                type Rules = ();
                fn apply(&mut self, _: $event) {}
            }
            impl crate::domain::command::Decide<$aggregate> for () {
                fn decide(self, _: &$aggregate, _: &()) -> Result<$event, NeverRejected> {
                    Ok($decided)
                }
            }
        };
    }

    /// The doors of a hall closed, in two versions: the second takes the hall, the time and the shift from the
    /// envelope of the stored event.
    #[derive(Debug, Clone, PartialEq, serde::Deserialize)]
    #[crate::domain::event::event(name = "doors_closed", version = 1, test = false)]
    struct DoorsClosedV1 {
        by: String,
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    #[crate::domain::event::event(name = "doors_closed", version = 2, previous = DoorsClosedV1, test = false)]
    struct DoorsClosed {
        by: String,
        hall: String,
        closed_at: DateTime<Utc>,
        shift: Option<String>,
    }
    impl crate::domain::event::Step<DoorsClosedV1> for DoorsClosed {
        fn step(v1: DoorsClosedV1, stored: &Stored<'_>) -> Self {
            Self {
                by: v1.by,
                hall: stored.aggregate_id.to_owned(),
                closed_at: stored.recorded_at,
                shift: stored.metadata.get("shift").cloned(),
            }
        }
    }
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize, crate::domain::event::Events)]
    enum ShiftEvent {
        DoorsClosed(DoorsClosed),
    }
    test_aggregate!(
        Shift,
        "shift",
        ShiftEvent,
        ShiftEvent::DoorsClosed(DoorsClosed {
            by: String::new(),
            hall: String::new(),
            closed_at: DateTime::UNIX_EPOCH,
            shift: None,
        })
    );

    fn stored_doors_closed() -> SerializedEvent {
        SerializedEvent {
            aggregate_id: "hall-7".into(),
            sequence: 12,
            aggregate_type: "shift".into(),
            event_type: "doors_closed".into(),
            event_version: 1,
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now().trunc_subsecs(6),
            payload: r#"{"by":"owl"}"#.into(),
            metadata: r#"{"shift":"night"}"#.into(),
        }
    }

    #[test]
    fn a_stored_event_of_an_older_version_becomes_the_envelope_of_the_current_one() {
        let stored = stored_doors_closed();
        let envelope = EventEnvelope::<Shift>::try_from(stored.clone()).unwrap();
        let expected = DoorsClosed {
            by: "owl".into(),
            hall: envelope.aggregate_id.clone(),
            closed_at: envelope.recorded_at,
            shift: envelope.metadata.get("shift").cloned(),
        };
        assert_eq!(envelope.payload, ShiftEvent::DoorsClosed(expected));
        assert_eq!(
            (
                envelope.aggregate_id.as_str(),
                envelope.payload.event_version(),
                envelope.metadata.get("shift").map(String::as_str)
            ),
            ("hall-7", 2, Some("night"))
        );
        assert_eq!(
            (
                envelope.sequence,
                envelope.command_id,
                envelope.correlation_id,
                envelope.recorded_at
            ),
            (stored.sequence, stored.command_id, stored.correlation_id, stored.recorded_at)
        );
        assert_eq!(serde_json::to_string(&envelope.metadata).unwrap(), stored.metadata);
        // Written again, the event is the current version.
        let written = SerializedEvent::try_from(&envelope).unwrap();
        assert_eq!((written.event_type.as_str(), written.event_version), ("doors_closed", 2));
    }

    /// An `Events` written by hand that decodes an old format in its own `decode` and forgets to list it.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Gauge {
        pascals: u64,
    }
    impl Events for Gauge {
        fn event_type(&self) -> &'static str {
            "gauge"
        }
        fn event_version(&self) -> i32 {
            2
        }
        fn decode(format: EventFormat<'_>, payload: &str, _: &Stored<'_>) -> Result<Self, DecodeError> {
            #[derive(serde::Deserialize)]
            struct GaugeV1 {
                bars: u64,
            }
            let payload_error = |source| DecodeError::Payload {
                event_type: "gauge".into(),
                event_version: format.event_version,
                source,
            };
            match (format.event_type, format.event_version) {
                ("gauge", 2) => serde_json::from_str(payload).map_err(payload_error),
                ("gauge", 1) => serde_json::from_str::<GaugeV1>(payload)
                    .map(|v1| Self {
                        pascals: v1.bars * 100_000,
                    })
                    .map_err(payload_error),
                _ => Err(DecodeError::unknown(format)),
            }
        }
    }
    test_aggregate!(GaugeAggregate, "gauge", Gauge, Gauge { pascals: 0 });

    /// An `Events` written by hand that reads two versions and lists both.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    enum MeterEvent {
        Read { litres: u64 },
    }
    impl Events for MeterEvent {
        const FORMATS: &'static [EventFormat<'static>] = &[
            EventFormat {
                event_type: "read",
                event_version: 1,
            },
            EventFormat {
                event_type: "read",
                event_version: 2,
            },
        ];
        fn event_type(&self) -> &'static str {
            "read"
        }
        fn event_version(&self) -> i32 {
            2
        }
        fn decode(format: EventFormat<'_>, payload: &str, _: &Stored<'_>) -> Result<Self, DecodeError> {
            #[derive(serde::Deserialize)]
            struct ReadV1 {
                cubic_metres: u64,
            }
            match (format.event_type, format.event_version) {
                ("read", 2) => serde_json::from_str(payload).map_err(|source| DecodeError::Payload {
                    event_type: "read".into(),
                    event_version: 2,
                    source,
                }),
                ("read", 1) => serde_json::from_str::<ReadV1>(payload)
                    .map(|v1| Self::Read {
                        litres: v1.cubic_metres * 1000,
                    })
                    .map_err(|source| DecodeError::Payload {
                        event_type: "read".into(),
                        event_version: 1,
                        source,
                    }),
                _ => Err(DecodeError::unknown(format)),
            }
        }
    }
    test_aggregate!(Meter, "meter", MeterEvent, MeterEvent::Read { litres: 0 });

    /// An `Events` written by hand whose list names the old version it reads and forgets the one it writes.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Dial {
        degrees: u64,
    }
    impl Events for Dial {
        const FORMATS: &'static [EventFormat<'static>] = &[EventFormat {
            event_type: "dial",
            event_version: 1,
        }];
        fn event_type(&self) -> &'static str {
            "dial"
        }
        fn event_version(&self) -> i32 {
            2
        }
    }
    test_aggregate!(DialAggregate, "dial", Dial, Dial { degrees: 0 });

    /// An `Events` written by hand whose `decode` panics on a marked payload.
    #[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
    struct Fuse {
        amps: u64,
    }
    impl Events for Fuse {
        fn event_type(&self) -> &'static str {
            "fuse"
        }
        fn event_version(&self) -> i32 {
            1
        }
        fn decode(_: EventFormat<'_>, payload: &str, _: &Stored<'_>) -> Result<Self, DecodeError> {
            assert!(payload != "boom", "a defect of the decoding: it panics on this payload");
            Ok(Self {
                amps: payload.len() as u64,
            })
        }
    }
    test_aggregate!(FuseAggregate, "fuse", Fuse, Fuse { amps: 0 });

    #[test]
    fn a_panic_of_the_decoding_is_the_failure_of_its_event() {
        let error = EventEnvelope::<FuseAggregate>::try_from(serialized("fuse", "fuse", 1, "boom")).unwrap_err();
        assert!(matches!(error, PersistenceError::Deserialization(_)));
        assert_eq!(error.to_string(), "the decoding of fuse v1 panicked");
        let source = std::error::Error::source(&error).and_then(|source| source.downcast_ref::<DecodeError>());
        assert!(matches!(source, Some(DecodeError::Panicked { event_type, event_version: 1 }) if event_type == "fuse"));
        // The next event of the same type decodes.
        let next = EventEnvelope::<FuseAggregate>::try_from(serialized("fuse", "fuse", 1, "ok")).unwrap();
        assert_eq!(next.payload, Fuse { amps: 2 });
    }

    fn serialized(aggregate_type: &str, event_type: &str, event_version: i32, payload: &str) -> SerializedEvent {
        SerializedEvent {
            aggregate_type: aggregate_type.into(),
            event_type: event_type.into(),
            event_version,
            payload: payload.into(),
            ..stored_doors_closed()
        }
    }

    #[test]
    fn a_decoding_written_by_hand_lists_every_format_it_reads_and_writes() {
        // Reading: an old format the decoding handles and the list does not name is refused, with the format.
        let old_gauge = serialized("gauge", "gauge", 1, r#"{"bars":2}"#);
        let error = EventEnvelope::<GaugeAggregate>::try_from(old_gauge).unwrap_err();
        assert!(matches!(error, PersistenceError::Deserialization(_)));
        assert_eq!(
            error.to_string(),
            "the events decode the format gauge v1 and do not list it in `FORMATS`"
        );
        let source = std::error::Error::source(&error).and_then(|source| source.downcast_ref::<DecodeError>());
        assert!(matches!(source, Some(DecodeError::Unlisted { event_type, event_version: 1 }) if event_type == "gauge"));
        // Its own version is read, and so is the old format of a decoding that lists it.
        let own = serialized("gauge", "gauge", 2, r#"{"pascals":7}"#);
        assert_eq!(
            EventEnvelope::<GaugeAggregate>::try_from(own).unwrap().payload,
            Gauge { pascals: 7 }
        );
        let old_meter = serialized("meter", "read", 1, r#"{"cubic_metres":3}"#);
        assert_eq!(
            EventEnvelope::<Meter>::try_from(old_meter).unwrap().payload,
            MeterEvent::Read { litres: 3000 }
        );
        // A format the decoding does not read at all is unknown, named by its text.
        let unknown_gauge = serialized("gauge", "gauge", 3, "{}");
        let error = EventEnvelope::<GaugeAggregate>::try_from(unknown_gauge).unwrap_err();
        assert!(matches!(error, PersistenceError::Deserialization(_)));
        assert_eq!(error.to_string(), "no event type reads the format gauge v3");
        let unknown_read = serialized("meter", "read", 3, "{}");
        let error = EventEnvelope::<Meter>::try_from(unknown_read).unwrap_err();
        assert!(matches!(error, PersistenceError::Deserialization(_)));
        assert_eq!(error.to_string(), "no event type reads the format read v3");
        // The derived enum passes both checks on an old version and on its own.
        let old = EventEnvelope::<Shift>::try_from(stored_doors_closed()).unwrap();
        let own = SerializedEvent::try_from(&old).unwrap();
        assert!(EventEnvelope::<Shift>::try_from(own).is_ok());

        // Writing: a non-empty list that misses the format the event writes refuses the write.
        let dial = stamped::<DialAggregate>("a", 1, Dial { degrees: 90 }, HashMap::new());
        let error = SerializedEvent::try_from(&dial).unwrap_err();
        assert!(matches!(error, PersistenceError::Unexpected(_)));
        assert_eq!(
            error.to_string(),
            "the events write the format dial v2 and do not list it in `FORMATS`"
        );
        // An empty list and a complete one both write.
        assert!(SerializedEvent::try_from(&stamped::<GaugeAggregate>("a", 1, Gauge { pascals: 1 }, HashMap::new())).is_ok());
        assert!(SerializedEvent::try_from(&stamped::<Meter>("a", 1, MeterEvent::Read { litres: 5 }, HashMap::new())).is_ok());
    }
}

use crate::{
    domain::{
        aggregate::Aggregate,
        command::CommandId,
        event::{EventEnvelope, Events},
    },
    journal::{PersistenceError, decode_stored, upcaster::EventUpcaster},
};
use chrono::{DateTime, Utc};
use std::convert::TryFrom;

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
    /// `Events::event_version` of the payload, or the version an upcaster brought it to.
    pub event_version: String,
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

/// The type and the version of a serialized event, side by side so that the two strings cannot be swapped: what an
/// [`EventUpcaster`] decides on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventFormat<'a> {
    pub event_type: &'a str,
    pub event_version: &'a str,
}

impl SerializedEvent {
    /// The type and the version of this event.
    pub fn format(&self) -> EventFormat<'_> {
        EventFormat {
            event_type: &self.event_type,
            event_version: &self.event_version,
        }
    }

    fn validate_aggregate_type<A: Aggregate>(&self) -> Result<(), PersistenceError> {
        if self.aggregate_type != A::TYPE {
            return Err(PersistenceError::Deserialization(EnvelopeMismatch::AggregateType.into()));
        }
        Ok(())
    }

    pub(crate) fn decode<A: Aggregate>(self, upcasters: &[Box<dyn EventUpcaster>]) -> Result<EventEnvelope<A>, PersistenceError> {
        self.validate_aggregate_type::<A>()?;
        self.upcast(upcasters).try_into()
    }

    pub(crate) fn upcast(self, upcasters: &[Box<dyn EventUpcaster>]) -> Self {
        upcasters.iter().fold(self, |event, upcaster| {
            if upcaster.can_upcast(event.format()) {
                upcaster.upcast(event)
            } else {
                event
            }
        })
    }
}

pub(crate) fn serialize_events<A: Aggregate>(events: &[EventEnvelope<A>]) -> Result<Vec<SerializedEvent>, PersistenceError> {
    events.iter().map(SerializedEvent::try_from).collect()
}

pub(crate) fn deserialize_events<A: Aggregate>(
    events: Vec<SerializedEvent>,
    upcasters: &[Box<dyn EventUpcaster>],
) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
    events.into_iter().map(|event| event.decode(upcasters)).collect()
}

impl<A: Aggregate> TryFrom<&EventEnvelope<A>> for SerializedEvent {
    type Error = PersistenceError;

    fn try_from(event: &EventEnvelope<A>) -> Result<Self, Self::Error> {
        Ok(Self {
            aggregate_id: event.aggregate_id.clone(),
            sequence: event.sequence,
            aggregate_type: A::TYPE.to_string(),
            event_type: event.payload.event_type().to_string(),
            event_version: event.payload.event_version().to_string(),
            command_id: event.command_id,
            correlation_id: event.correlation_id,
            recorded_at: event.recorded_at,
            payload: serde_json::to_string(&event.payload)?,
            metadata: serde_json::to_string(&event.metadata)?,
        })
    }
}

/// The typed envelope of a stored event: its aggregate type, event type and event version must be `A`'s, and its
/// payload and metadata must decode.
impl<A: Aggregate> TryFrom<SerializedEvent> for EventEnvelope<A> {
    type Error = PersistenceError;

    fn try_from(event: SerializedEvent) -> Result<Self, Self::Error> {
        event.validate_aggregate_type::<A>()?;
        let payload: A::Event = decode_stored(&event.payload)?;
        if event.event_type != payload.event_type() {
            return Err(PersistenceError::Deserialization(EnvelopeMismatch::EventType.into()));
        }
        if event.event_version != payload.event_version() {
            return Err(PersistenceError::Deserialization(EnvelopeMismatch::EventVersion.into()));
        }
        let metadata = decode_stored(&event.metadata)?;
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

#[derive(Debug, thiserror::Error)]
enum EnvelopeMismatch {
    #[error("aggregate type does not match the typed envelope")]
    AggregateType,
    #[error("event type does not match the decoded event")]
    EventType,
    #[error("event version is unsupported by the decoded event")]
    EventVersion,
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
    use crate::journal::upcaster::NumericVersionUpcaster;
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
            prop_assert_eq!(&serialized.event_type, "delta"); prop_assert_eq!(&serialized.event_version, "1");
            prop_assert_eq!(&serialized.payload, &delta.to_string());
            prop_assert_eq!(serde_json::from_str::<serde_json::Value>(&serialized.metadata).unwrap(), serde_json::json!(metadata));
            prop_assert_eq!((serialized.command_id, serialized.correlation_id, serialized.recorded_at), (envelope.command_id, envelope.correlation_id, envelope.recorded_at));
            let decoded = EventEnvelope::<Ledger>::try_from(serialized).unwrap();
            prop_assert_eq!(decoded.aggregate_id, id); prop_assert_eq!(decoded.sequence, sequence);
            prop_assert_eq!(decoded.payload, Delta(delta)); prop_assert_eq!(decoded.metadata, metadata);
            prop_assert_eq!((decoded.command_id, decoded.correlation_id, decoded.recorded_at), (envelope.command_id, envelope.correlation_id, envelope.recorded_at));
        }
    }
    proptest! {
        #![proptest_config(property_config())]
        #[test]
        fn property_version_chains_match_independent_upgrade_model(initial in 0usize..9, value in -1000i64..1000, increments in prop::collection::vec(-20i64..20, 0..8)) {
            let original=SerializedEvent { aggregate_id: "🦀".into(), sequence: 37, aggregate_type: Ledger::TYPE.into(), event_type: "delta".into(), event_version: format!("0.{initial}.0"), command_id: CommandId::generate(), correlation_id: CommandId::generate(), recorded_at: Utc::now().trunc_subsecs(6), payload: value.to_string(), metadata: r#"{"trace":"данные"}"#.into() };
            let mut upcasters:Vec<Box<dyn EventUpcaster>>=Vec::new();
            for (index,increment) in increments.iter().copied().enumerate() {
                upcasters.push(Box::new(NumericVersionUpcaster::try_new("delta",&format!("0.{}.0",index+1),Box::new(move |v|serde_json::json!(v.as_i64().unwrap()+increment))).unwrap()));
            }
            let expected=value+increments.iter().skip(initial).sum::<i64>();
            let upgraded=original.clone().upcast(&upcasters);
            prop_assert_eq!(upgraded.payload,expected.to_string());
            prop_assert_eq!(upgraded.event_version,format!("0.{}.0",initial.max(increments.len())));
            prop_assert_eq!(upgraded.aggregate_id,original.aggregate_id);prop_assert_eq!(upgraded.sequence,original.sequence);
            prop_assert_eq!(upgraded.aggregate_type,original.aggregate_type);prop_assert_eq!(upgraded.event_type,original.event_type);prop_assert_eq!(upgraded.metadata,original.metadata);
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
    #[test]
    fn upcaster_chain_preserves_identity_metadata_and_uses_each_previous_version() {
        let original = SerializedEvent {
            aggregate_id: "🦀".into(),
            sequence: 42,
            aggregate_type: Ledger::TYPE.into(),
            event_type: "delta".into(),
            event_version: "0.1.0".into(),
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now().trunc_subsecs(6),
            payload: r#"{"old":3}"#.into(),
            metadata: r#"{"trace":"данные"}"#.into(),
        };
        let upcasters: Vec<Box<dyn EventUpcaster>> = vec![
            Box::new(
                NumericVersionUpcaster::try_new(
                    "delta",
                    "0.2.0",
                    Box::new(|v| serde_json::json!({"next": v["old"].as_i64().unwrap()+1})),
                )
                .unwrap(),
            ),
            Box::new(
                NumericVersionUpcaster::try_new(
                    "delta",
                    "1.0.0",
                    Box::new(|v| serde_json::json!(v["next"].as_i64().unwrap() * 2)),
                )
                .unwrap(),
            ),
        ];
        let upcasted = original.clone().upcast(&upcasters);
        assert_eq!(upcasted.aggregate_id, original.aggregate_id);
        assert_eq!(upcasted.sequence, original.sequence);
        assert_eq!(upcasted.aggregate_type, original.aggregate_type);
        assert_eq!(upcasted.event_type, original.event_type);
        assert_eq!(upcasted.event_version, "1.0.0");
        assert_eq!(upcasted.payload, "8");
        assert_eq!(upcasted.metadata, original.metadata);
        assert_eq!(
            (upcasted.command_id, upcasted.correlation_id, upcasted.recorded_at),
            (original.command_id, original.correlation_id, original.recorded_at)
        );
        for (kind, version) in [("other", "0.1.0"), ("delta", "2.0.0"), ("delta", "unknown")] {
            let mut unmatched = original.clone();
            unmatched.event_type = kind.into();
            unmatched.event_version = version.into();
            assert_eq!(unmatched.clone().upcast(&upcasters), unmatched);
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
    fn typed_envelope_rejects_foreign_aggregate_before_upcasting() {
        struct MustNotRun;
        impl EventUpcaster for MustNotRun {
            fn can_upcast(&self, _: EventFormat<'_>) -> bool {
                panic!("foreign aggregate reached upcaster")
            }
            fn upcast(&self, _: SerializedEvent) -> SerializedEvent {
                panic!("foreign aggregate reached upcaster")
            }
        }
        let mut event = valid_envelope();
        event.aggregate_type = "foreign".into();
        assert!(matches!(
            EventEnvelope::<Ledger>::try_from(event.clone()),
            Err(PersistenceError::Deserialization(_))
        ));
        assert!(matches!(
            deserialize_events::<Ledger>(vec![event], &[Box::new(MustNotRun)]),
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
    #[test]
    fn typed_envelope_rejects_an_unsupported_version() {
        let mut event = valid_envelope();
        event.event_version = "999".into();
        assert!(matches!(
            EventEnvelope::<Ledger>::try_from(event.clone()),
            Err(PersistenceError::Deserialization(_))
        ));
        assert!(matches!(
            deserialize_events::<Ledger>(vec![event], &[Box::new(Upgrade("0", "1"))]),
            Err(PersistenceError::Deserialization(_))
        ));
    }
    struct Upgrade(&'static str, &'static str);
    impl EventUpcaster for Upgrade {
        fn can_upcast(&self, format: EventFormat<'_>) -> bool {
            format.event_type == "delta" && format.event_version == self.0
        }
        fn upcast(&self, mut event: SerializedEvent) -> SerializedEvent {
            event.event_version = self.1.into();
            event.payload = (event.payload.parse::<i64>().unwrap() + 1).to_string();
            event
        }
    }
    #[test]
    fn typed_envelope_accepts_a_chain_ending_at_the_domain_contract() {
        let mut event = valid_envelope();
        event.event_version = "0".into();
        let decoded = deserialize_events::<Ledger>(
            vec![event.clone()],
            &[Box::new(Upgrade("0", "0.5")), Box::new(Upgrade("0.5", "1"))],
        )
        .unwrap()
        .pop()
        .unwrap();
        assert_eq!(decoded.payload, Delta(6));
        assert_eq!(decoded.aggregate_id, event.aggregate_id);
        assert_eq!(decoded.sequence, event.sequence);
        assert_eq!(serde_json::to_string(&decoded.metadata).unwrap(), event.metadata);
        assert_eq!(
            (decoded.command_id, decoded.correlation_id, decoded.recorded_at),
            (event.command_id, event.correlation_id, event.recorded_at)
        );
    }
    proptest! {
        #![proptest_config(property_config())]
        #[test]
        fn property_envelope_identity_corruption_is_rejected(mask in 1u8..8, suffix in ".{0,30}", value in any::<i32>()) {
            let mut event=valid_envelope();event.payload=value.to_string();
            let invalid=format!("unsupported-{suffix}");
            if mask&1!=0 { event.aggregate_type=invalid.clone(); }
            if mask&2!=0 { event.event_type=invalid.clone(); }
            if mask&4!=0 { event.event_version=invalid; }
            prop_assert!(matches!(EventEnvelope::<Ledger>::try_from(event),Err(PersistenceError::Deserialization(_))));
        }
    }
}

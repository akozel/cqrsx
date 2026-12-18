//! The macros as a downstream crate uses them: what their expansions do once compiled, on the edges the
//! examples leave out (chains of versions, shapes of event types, raw field names, enums without variants, an
//! overridden code).
// Test code: a panic is the failed check (rule 8 of .claude/rules/rust-style.md); clippy.toml allows it only inside
// `#[test]` functions, not in the helpers of this crate.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::indexing_slicing
)]
use cqrsx_core::{
    command::{CommandError, CommandExecutor, CommitReport, metadata::CommandMetadata},
    domain::{
        aggregate::Aggregate,
        command::{Command, CommandId, Decide},
        event::{DecodeError, Event, EventFormat, Events, Step, Stored, event},
        rejection::Rejection,
    },
    task::{NewTask, Task, attempt::TaskAttempt, format::TaskFormat, task},
    worker::{
        TaskHandler, TaskResult,
        adapter::{TaskAdapter, json::JsonTaskAdapter},
        context::{Executors, TaskCommand, TaskContext},
        dependencies::DependencyId,
        dispatcher::TaskDispatcherError,
        handlers::TaskHandlers,
        task_handler,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    fmt::{Debug, Display},
    sync::{Arc, Mutex},
};
use uuid::Uuid;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "SeatBooked", version = 1, test = false)]
struct SeatBooked {
    seat: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[event(name = "Noted", version = 1, test = false)]
struct Noted {
    note: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
#[serde(tag = "type")]
enum ConcertEvent {
    SeatBooked(SeatBooked),
    Noted(Noted),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
enum NoEvent {}

#[test]
fn derived_events_store_the_name_and_the_version_of_each_payload() {
    assert_eq!((SeatBooked::TYPE, SeatBooked::VERSION), ("SeatBooked", 1));
    assert_eq!((Noted::TYPE, Noted::VERSION), ("Noted", 1));
    let booked = ConcertEvent::SeatBooked(SeatBooked { seat: "B4".into() });
    let noted = ConcertEvent::Noted(Noted { note: "late".to_owned() });
    assert_eq!((booked.event_type(), booked.event_version()), ("SeatBooked", 1));
    assert_eq!((noted.event_type(), noted.event_version()), ("Noted", 1));
    // The derive leaves serde's attributes alone: the enum's own serde is still tagged by the variant.
    assert_eq!(
        serde_json::to_value(&noted).unwrap(),
        serde_json::json!({ "type": "Noted", "note": "late" })
    );
    // An enum without events dispatches nothing; it only has to compile.
    let _: fn(&NoEvent) -> (&'static str, i32) = |never| (never.event_type(), never.event_version());
}

/// The chain of versions and the shapes of event types, as an application declares them: `SeatBooked` in three
/// versions (the first stored under its old name `TicketSold`), two events that never changed, event types that are not
/// a struct with fields, and the `Events` written by hand.
mod chain {
    use super::*;
    use chrono::{DateTime, Utc};
    use std::collections::HashMap;

    /// Version 1, stored as `TicketSold`: the price in whole euros.
    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[event(name = "TicketSold", version = 1, test = false)]
    pub(super) struct SeatBookedV1 {
        pub(super) seat: String,
        pub(super) price: u32,
    }

    /// Version 2: the price in cents.
    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1, test = false)]
    pub(super) struct SeatBookedV2 {
        pub(super) seat: String,
        pub(super) price_cents: u64,
    }

    impl From<SeatBookedV1> for SeatBookedV2 {
        fn from(v1: SeatBookedV1) -> Self {
            Self {
                seat: v1.seat,
                price_cents: u64::from(v1.price) * 100,
            }
        }
    }

    /// Version 3, the current one: the seat as its row and number. A seat that does not parse becomes row `?`,
    /// number 0: the step is total.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "SeatBooked", version = 3, previous = SeatBookedV2, test = false)]
    pub(super) struct SeatBooked {
        pub(super) row: char,
        pub(super) number: u8,
        pub(super) price_cents: u64,
    }

    impl From<SeatBookedV2> for SeatBooked {
        fn from(v2: SeatBookedV2) -> Self {
            let mut text = v2.seat.chars();
            let row = text.next().filter(char::is_ascii_uppercase);
            let number = text.as_str().parse().ok();
            match (row, number) {
                (Some(row), Some(number)) => Self {
                    row,
                    number,
                    price_cents: v2.price_cents,
                },
                _ => Self {
                    row: '?',
                    number: 0,
                    price_cents: v2.price_cents,
                },
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "ConcertAnnounced", version = 1, test = false)]
    pub(super) struct ConcertAnnounced {
        pub(super) artist: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "BookingCancelled", version = 1, test = false)]
    pub(super) struct BookingCancelled {
        pub(super) seat: String,
    }

    /// The enum of the aggregate: it did not change in any of the three releases. Its own serde (here with a tag, for
    /// the application's API) is not what the journal stores.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    #[serde(tag = "type")]
    pub(super) enum ConcertEvent {
        ConcertAnnounced(ConcertAnnounced),
        SeatBooked(SeatBooked),
        BookingCancelled(BookingCancelled),
    }

    /// An `Events` written by hand: two methods, as before.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub(super) enum CounterEvent {
        Opened,
        Incremented { by: u32 },
    }

    impl Events for CounterEvent {
        fn event_type(&self) -> &'static str {
            match self {
                Self::Opened => "opened",
                Self::Incremented { .. } => "incremented",
            }
        }
        fn event_version(&self) -> i32 {
            1
        }
    }

    /// Event types that are not a struct with fields: a unit struct, a tuple struct, an enum.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "DoorsOpened", version = 1, test = false)]
    pub(super) struct DoorsOpened;

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "Delta", version = 1, test = false)]
    pub(super) struct Delta(pub(super) i64);

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "Access", version = 1, test = false)]
    pub(super) enum Access {
        Granted,
        Refused { reason: String },
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    pub(super) enum GateEvent {
        DoorsOpened(DoorsOpened),
        Delta(Delta),
        Access(Access),
    }

    /// A field removed from an event without a new version: `Noted` once had `author`; the stored JSON still has it.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "Noted", version = 1, test = false)]
    pub(super) struct Noted {
        pub(super) text: String,
        /// Added later with a default: an old stored event has no such key.
        #[serde(default)]
        pub(super) pinned: bool,
    }

    /// What a node of an older release still has: the field the newer release removed is required here.
    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[event(name = "Noted", version = 1, test = false)]
    pub(super) struct NotedWithAuthor {
        pub(super) text: String,
        pub(super) author: String,
    }

    /// A new field that the old payload does not have and its envelope does: the hall, when the doors were closed and
    /// in which shift.
    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[event(name = "DoorsClosed", version = 1, test = false)]
    pub(super) struct DoorsClosedV1 {
        pub(super) by: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "DoorsClosed", version = 2, previous = DoorsClosedV1, test = false)]
    pub(super) struct DoorsClosed {
        pub(super) by: String,
        pub(super) hall: String,
        pub(super) closed_at: DateTime<Utc>,
        pub(super) shift: Option<String>,
    }

    /// The step reads the envelope, so it is written as `Step` and not as `From`. It is total all the same.
    impl Step<DoorsClosedV1> for DoorsClosed {
        fn step(v1: DoorsClosedV1, stored: &Stored<'_>) -> Self {
            Self {
                by: v1.by,
                hall: stored.aggregate_id.to_owned(),
                closed_at: stored.recorded_at,
                shift: stored.metadata.get("shift").cloned(),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    pub(super) enum ShiftEvent {
        DoorsClosed(DoorsClosed),
    }

    /// An `Events` written by hand that reads two versions: its own `decode` and its own list of formats.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub(super) enum MeterEvent {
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
            #[derive(Deserialize)]
            struct ReadV1 {
                cubic_metres: u64,
            }
            let payload_error = |source| DecodeError::Payload {
                event_type: "read".into(),
                event_version: format.event_version,
                source,
            };
            match (format.event_type, format.event_version) {
                ("read", 2) => serde_json::from_str(payload).map_err(payload_error),
                ("read", 1) => serde_json::from_str::<ReadV1>(payload)
                    .map(|v1| Self::Read {
                        litres: v1.cubic_metres * 1000,
                    })
                    .map_err(payload_error),
                _ => Err(DecodeError::unknown(format)),
            }
        }
    }

    /// An envelope for a step: the hall, the sequence, the instant and the metadata a test chooses.
    pub(super) fn stored<'a>(aggregate_id: &'a str, metadata: &'a HashMap<String, String>) -> Stored<'a> {
        let command_id = CommandId::generate();
        Stored {
            aggregate_id,
            sequence: 12,
            command_id,
            correlation_id: command_id,
            recorded_at: recorded_at(),
            metadata,
        }
    }

    pub(super) fn recorded_at() -> DateTime<Utc> {
        DateTime::from_timestamp_micros(1_700_000_000_000_000).unwrap()
    }

    /// Decodes `payload` stored as `(event_type, event_version)` into the events of a concert.
    fn stored_concert_event(event_type: &str, event_version: i32, payload: &str) -> Result<ConcertEvent, DecodeError> {
        let metadata = HashMap::new();
        ConcertEvent::decode(
            EventFormat {
                event_type,
                event_version,
            },
            payload,
            &stored("concert-1", &metadata),
        )
    }

    fn current() -> ConcertEvent {
        ConcertEvent::SeatBooked(SeatBooked {
            row: 'B',
            number: 4,
            price_cents: 8000,
        })
    }

    #[test]
    fn every_stored_version_reads_as_the_current_one() {
        assert_eq!(
            stored_concert_event("TicketSold", 1, r#"{"seat":"B4","price":80}"#).unwrap(),
            current()
        );
        assert_eq!(
            stored_concert_event("SeatBooked", 2, r#"{"seat":"B4","price_cents":8000}"#).unwrap(),
            current()
        );
        assert_eq!(
            stored_concert_event("SeatBooked", 3, r#"{"row":"B","number":4,"price_cents":8000}"#).unwrap(),
            current()
        );
    }

    #[test]
    fn the_formats_of_the_aggregate_are_a_constant_in_the_order_of_its_variants() {
        let formats: Vec<(&str, i32)> = ConcertEvent::FORMATS
            .iter()
            .map(|format| (format.event_type, format.event_version))
            .collect();
        assert_eq!(
            formats,
            [
                ("ConcertAnnounced", 1),
                ("TicketSold", 1),
                ("SeatBooked", 2),
                ("SeatBooked", 3),
                ("BookingCancelled", 1)
            ]
        );
    }

    #[test]
    fn a_format_nobody_reads_is_unknown_and_names_itself() {
        for (event_type, event_version) in [("SeatBooked", 4), ("SeatBooked", 1), ("TicketSold", 2), ("SeatMoved", 1)] {
            let error = stored_concert_event(event_type, event_version, "{}").unwrap_err();
            assert!(
                matches!(&error, DecodeError::UnknownFormat { event_type: found, event_version: version }
                    if found == event_type && *version == event_version),
                "{error:?}"
            );
            assert_eq!(
                error.to_string(),
                format!("no event type reads the format {event_type} v{event_version}")
            );
        }
        assert_eq!(
            stored_concert_event("SeatBooked", 4, "{}").unwrap_err().to_string(),
            "no event type reads the format SeatBooked v4"
        );
    }

    #[test]
    fn a_payload_that_does_not_decode_names_the_format_it_is_stored_under() {
        let error = stored_concert_event("TicketSold", 1, r#"{"seat":"B4"}"#).unwrap_err();
        assert!(
            matches!(&error, DecodeError::Payload { event_type, event_version: 1, .. } if event_type == "TicketSold"),
            "{error:?}"
        );
        assert_eq!(
            error.to_string(),
            "the payload of TicketSold v1 does not decode: missing field `price` at line 1 column 13"
        );
    }

    #[test]
    fn a_seat_that_does_not_parse_is_still_an_event_because_the_step_is_total() {
        let read = stored_concert_event("SeatBooked", 2, r#"{"seat":"??","price_cents":8000}"#).unwrap();
        assert_eq!(
            read,
            ConcertEvent::SeatBooked(SeatBooked {
                row: '?',
                number: 0,
                price_cents: 8000
            })
        );
    }

    #[test]
    fn the_journal_stores_the_json_of_the_event_type_without_the_tag_of_the_enum() {
        assert_eq!(current().encode().unwrap(), r#"{"row":"B","number":4,"price_cents":8000}"#);
        assert_eq!((current().event_type(), current().event_version()), ("SeatBooked", 3));
        // The enum's own serde, which the application may use for its API, is another JSON.
        assert_eq!(
            serde_json::to_string(&current()).unwrap(),
            r#"{"type":"SeatBooked","row":"B","number":4,"price_cents":8000}"#
        );
    }

    #[test]
    fn an_events_written_by_hand_is_stored_whole_under_the_format_each_value_reports() {
        let metadata = HashMap::new();
        let stored = stored("counter-1", &metadata);
        let event = CounterEvent::Incremented { by: 2 };
        let payload = event.encode().unwrap();
        assert_eq!(payload, r#"{"Incremented":{"by":2}}"#);
        let incremented = EventFormat {
            event_type: "incremented",
            event_version: 1,
        };
        assert_eq!(CounterEvent::decode(incremented, &payload, &stored).unwrap(), event);
        // The stored columns must be those of the decoded value: another type or version is unknown.
        for wrong in [
            EventFormat {
                event_type: "opened",
                event_version: 1,
            },
            EventFormat {
                event_type: "incremented",
                event_version: 2,
            },
        ] {
            let error = CounterEvent::decode(wrong, &payload, &stored).unwrap_err();
            assert!(matches!(error, DecodeError::UnknownFormat { .. }), "{error:?}");
        }
        assert!(CounterEvent::FORMATS.is_empty(), "it lists no formats");
    }

    #[test]
    fn a_unit_struct_a_tuple_struct_and_an_enum_are_event_types_as_any_other() {
        let metadata = HashMap::new();
        let stored = stored("gate-1", &metadata);
        for event in [
            GateEvent::DoorsOpened(DoorsOpened),
            GateEvent::Delta(Delta(-7)),
            GateEvent::Access(Access::Granted),
            GateEvent::Access(Access::Refused {
                reason: "sold out".into(),
            }),
        ] {
            let payload = event.encode().unwrap();
            let format = EventFormat {
                event_type: event.event_type(),
                event_version: event.event_version(),
            };
            assert_eq!(GateEvent::decode(format, &payload, &stored).unwrap(), event, "{payload}");
        }
        assert_eq!(GateEvent::DoorsOpened(DoorsOpened).encode().unwrap(), "null");
        assert_eq!(GateEvent::Delta(Delta(-7)).encode().unwrap(), "-7");
    }

    #[test]
    fn a_removed_field_and_a_field_with_a_default_need_no_new_version_and_an_older_node_stops_on_the_new_event() {
        let metadata = HashMap::new();
        let stored = stored("note-1", &metadata);
        let noted = EventFormat {
            event_type: "Noted",
            event_version: 1,
        };
        // The stored event of the older release has `author`, which the code dropped, and no `pinned`.
        let old = <Noted as Event>::decode(noted, r#"{"text":"hi","author":"fox"}"#, &stored).unwrap();
        assert_eq!(
            old,
            Noted {
                text: "hi".into(),
                pinned: false
            }
        );
        // The event the newer release writes has no `author`: the older node, which requires it, does not decode it.
        let new = serde_json::to_string(&Noted {
            text: "hi".into(),
            pinned: true,
        })
        .unwrap();
        let by_the_older_node = <NotedWithAuthor as Event>::decode(noted, &new, &stored).unwrap_err();
        assert!(
            matches!(by_the_older_node, DecodeError::Payload { .. }),
            "{by_the_older_node:?}"
        );
    }

    #[test]
    fn an_events_written_by_hand_reads_two_versions_with_its_own_decoding_and_lists_its_formats() {
        let metadata = HashMap::new();
        let stored = stored("meter-1", &metadata);
        let read = |version, payload| {
            MeterEvent::decode(
                EventFormat {
                    event_type: "read",
                    event_version: version,
                },
                payload,
                &stored,
            )
        };
        assert_eq!(read(1, r#"{"cubic_metres":3}"#).unwrap(), MeterEvent::Read { litres: 3000 });
        assert_eq!(
            read(2, r#"{"Read":{"litres":3000}}"#).unwrap(),
            MeterEvent::Read { litres: 3000 }
        );
        assert!(matches!(read(3, "{}").unwrap_err(), DecodeError::UnknownFormat { .. }));
        let listed: Vec<(&str, i32)> = MeterEvent::FORMATS
            .iter()
            .map(|format| (format.event_type, format.event_version))
            .collect();
        assert_eq!(listed, [("read", 1), ("read", 2)], "it names both versions it reads");
    }

    #[test]
    fn a_step_reads_the_envelope_of_the_stored_event() {
        let metadata = HashMap::from([("shift".to_owned(), "night".to_owned())]);
        let closed = EventFormat {
            event_type: "DoorsClosed",
            event_version: 1,
        };
        let read = ShiftEvent::decode(closed, r#"{"by":"owl"}"#, &stored("hall-7", &metadata)).unwrap();
        let expected = DoorsClosed {
            by: "owl".into(),
            hall: "hall-7".into(),
            closed_at: recorded_at(),
            shift: Some("night".into()),
        };
        assert_eq!(read, ShiftEvent::DoorsClosed(expected));
        // Without the metadata the step still gives an event: it is total.
        let none = HashMap::new();
        let read = ShiftEvent::decode(closed, r#"{"by":"owl"}"#, &stored("hall-7", &none)).unwrap();
        assert!(matches!(read, ShiftEvent::DoorsClosed(DoorsClosed { shift: None, .. })));
    }
}

#[derive(Serialize)]
#[task(name = "send_e_ticket", version = 2)]
struct SendETicket<'a> {
    seat: &'a str,
}

#[test]
fn a_derived_task_has_its_format_and_publishes() {
    assert_eq!((SendETicket::TYPE, SendETicket::VERSION), ("send_e_ticket", 2));
    assert_eq!(TaskFormat::of::<SendETicket>().to_string(), "send_e_ticket v2");
    let task = NewTask::try_new(SendETicket { seat: "B4" }).unwrap();
    assert_eq!(
        (task.format().to_string(), task.payload()),
        ("send_e_ticket v2".to_owned(), &json!({ "seat": "B4" }))
    );
}

/// An event and a task whose attributes stand above their derives and are written by their paths, with nothing of
/// cqrsx imported: serde reads the type as it is written.
mod above_the_derives {
    use serde::{Deserialize, Serialize};

    #[cqrsx_core::domain::event::event(name = "SeatMoved", version = 1, test = false)]
    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub(super) struct SeatMoved {
        #[serde(default)]
        pub(super) new_seat: String,
    }

    #[cqrsx_core::task::task(name = "move_seat", version = 1)]
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct MoveSeat {
        #[serde(default)]
        pub(super) row: String,
        pub(super) seat: String,
    }
}

#[test]
fn an_attribute_stands_above_the_derives_of_its_type_as_well_as_below_them() {
    use above_the_derives::{MoveSeat, SeatMoved};
    assert_eq!((SeatMoved::TYPE, SeatMoved::VERSION), ("SeatMoved", 1));
    let format = EventFormat {
        event_type: "SeatMoved",
        event_version: 1,
    };
    assert_eq!(SeatMoved::FORMATS, [format]);
    let metadata = std::collections::HashMap::new();
    let command_id = CommandId::generate();
    let stored = Stored {
        aggregate_id: "hall-1",
        sequence: 1,
        command_id,
        correlation_id: command_id,
        recorded_at: chrono::Utc::now(),
        metadata: &metadata,
    };
    let moved = SeatMoved::decode(format, r#"{"newSeat":"C1"}"#, &stored).unwrap();
    assert_eq!(moved, SeatMoved { new_seat: "C1".into() });
    assert_eq!(serde_json::to_value(&moved).unwrap(), json!({ "newSeat": "C1" }));

    assert_eq!((MoveSeat::TYPE, MoveSeat::VERSION), ("move_seat", 1));
    let task = NewTask::try_new(MoveSeat {
        row: "C".into(),
        seat: "C1".into(),
    })
    .unwrap();
    assert_eq!(task.payload(), &json!({ "row": "C", "seat": "C1" }));
    assert_eq!(
        serde_json::from_value::<MoveSeat>(json!({ "seat": "C1" })).unwrap().row,
        "",
        "the serde attributes of the type are kept"
    );
}

/// A refund of a tenant.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[task(name = "issue_refund", version = 1)]
struct IssueRefund {
    tenant: String,
    amount: u32,
    r#type: u8,
}

/// Hands the decoded refund and the metadata of its attempt to the test.
struct Refunds(std::sync::Arc<std::sync::Mutex<Vec<(IssueRefund, serde_json::Value)>>>);

impl TaskHandler<IssueRefund> for Refunds {
    async fn handle(&self, refund: IssueRefund, ctx: &TaskContext, _: TaskCommand) -> TaskResult {
        self.0.lock().unwrap().push((refund, ctx.attempt().metadata().clone()));
        TaskResult::Done
    }
}

#[tokio::test]
async fn the_body_of_a_derived_task_is_its_payload_and_its_metadata_is_what_the_application_gave() {
    let refund = || IssueRefund {
        tenant: "acme".into(),
        amount: 80,
        r#type: 2,
    };
    let task = NewTask::try_new(refund()).unwrap().with_metadata([("trace_id", "t-1")]);
    assert_eq!(task.payload(), &json!({ "tenant": "acme", "amount": 80, "type": 2 }));
    assert_eq!(task.metadata(), &json!({ "trace_id": "t-1" }));
    // The runtime claims the row as it was written: the handler gets the payload from the body alone.
    let claim = TaskAttempt::try_new(
        task.id(),
        task.format().clone(),
        task.payload().clone(),
        task.metadata().clone(),
        1,
    )
    .unwrap();
    let decoded = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let adapter = JsonTaskAdapter::new(Refunds(decoded.clone()));
    let invoke = |attempt: TaskAttempt| {
        let command = TaskCommand::new(&attempt, Executors::default());
        let ctx = TaskContext::new(attempt, std::time::Duration::ZERO);
        let adapter = &adapter;
        async move { adapter.invoke(&ctx, command).await }
    };
    assert_eq!(invoke(claim).await, Ok(TaskResult::Done));
    assert_eq!(
        invoke(TaskAttempt::try_first(&refund(), json!({})).unwrap()).await,
        Ok(TaskResult::Done)
    );
    assert_eq!(
        *decoded.lock().unwrap(),
        [(refund(), json!({ "trace_id": "t-1" })), (refund(), json!({}))]
    );
}

#[derive(Debug, Serialize)]
struct Seat {
    row: char,
    number: u8,
}

#[derive(Debug, thiserror::Error, Rejection)]
enum BookingError<T: Serialize + Debug> {
    #[error("sold out")]
    SoldOut,
    #[error("seat taken")]
    SeatTaken { seat: Seat, by: String, booking_id: Uuid },
    #[error("wrong")]
    #[rejection(code = "r3_unknown")]
    Unknown { r#type: T },
    #[error("nothing")]
    Nothing {},
}

#[derive(Debug, Rejection)]
enum NoRejection {}

#[test]
fn derived_rejections_report_their_codes_and_fields() {
    let reported = [
        BookingError::SoldOut,
        BookingError::SeatTaken {
            seat: Seat { row: 'B', number: 4 },
            by: "Fox".into(),
            booking_id: Uuid::from_u128(1),
        },
        BookingError::Unknown { r#type: 9_u32 },
        BookingError::Nothing {},
    ]
    .iter()
    .map(|error| (error.code(), error.parameters()))
    .collect::<Vec<_>>();
    assert_eq!(
        reported,
        [
            ("sold_out", json!({})),
            (
                "seat_taken",
                json!({ "seat": { "row": "B", "number": 4 }, "by": "Fox", "booking_id": "00000000-0000-0000-0000-000000000001" })
            ),
            ("r3_unknown", json!({ "type": 9 })),
            ("nothing", json!({})),
        ]
    );
    // An enum without rejections reports nothing; it only has to compile.
    let _: fn(&NoRejection) -> (&'static str, serde_json::Value) = |never| (never.code(), never.parameters());
}

#[derive(Command)]
struct BookSeat {
    seat: String,
    r#type: u8,
}

#[derive(Command)]
struct Ping;

#[derive(Command)]
struct Note<T: Display> {
    note: T,
}

#[derive(Command)]
struct r#Move(u8);

#[test]
fn a_derived_command_reports_the_name_of_its_type() {
    let book = BookSeat {
        seat: "B4".into(),
        r#type: 2,
    };
    assert_eq!(book.name(), "BookSeat");
    assert_eq!(
        (book.seat.as_str(), book.r#type),
        ("B4", 2),
        "the fields are the command's only"
    );
    assert_eq!(Ping.name(), "Ping");
    let note = Note { note: 'x' };
    assert_eq!((note.name(), note.note.to_string()), ("Note", "x".to_owned()));
    assert_eq!(
        (r#Move(1).name(), r#Move(1).0),
        ("Move", 1),
        "a raw name is reported without its prefix"
    );
}

/// A tally that adds and resets: two command types, each deciding in its own `impl`.
#[derive(Debug, Default, Serialize, Deserialize)]
struct Tally(u32);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum Counted {
    Added(u32),
    Reset,
}

impl Events for Counted {
    fn event_type(&self) -> &'static str {
        "counted"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Debug, PartialEq, thiserror::Error)]
#[error("over the limit")]
struct OverTheLimit;

impl Aggregate for Tally {
    const TYPE: &'static str = "tally";
    type Id = String;
    type Command = TallyCommand;
    type Event = Counted;
    type Rejection = OverTheLimit;
    type Rules = u32;

    fn apply(&mut self, event: Counted) {
        match event {
            Counted::Added(value) => self.0 += value,
            Counted::Reset => self.0 = 0,
        }
    }
}

#[derive(Command)]
struct Add {
    value: u32,
}

impl Decide<Tally> for Add {
    fn decide(self, tally: &Tally, limit: &u32) -> Result<Counted, OverTheLimit> {
        if tally.0 + self.value > *limit {
            return Err(OverTheLimit);
        }
        Ok(Counted::Added(self.value))
    }
}

#[derive(Command)]
struct Reset;

impl Decide<Tally> for Reset {
    fn decide(self, _: &Tally, _: &u32) -> Result<Counted, OverTheLimit> {
        Ok(Counted::Reset)
    }
}

#[derive(Command, Decide)]
enum TallyCommand {
    Add(Add),
    Reset(Reset),
}

/// A generic enum of commands: one variant, its type a parameter.
#[derive(Command, Decide)]
enum Only<C> {
    One(C),
}

#[derive(Command, Decide)]
enum NoCommand {}

#[test]
fn derived_commands_route_every_variant_to_its_decision_and_report_it() {
    let add = |value| TallyCommand::Add(Add { value });
    let decide = |command: TallyCommand| {
        let mut tally = Tally::default();
        tally.apply(Counted::Added(3));
        command.decide(&tally, &5)
    };
    assert_eq!(decide(add(2)), Ok(Counted::Added(2)));
    assert_eq!(decide(add(3)), Err(OverTheLimit));
    assert_eq!(decide(TallyCommand::Reset(Reset)), Ok(Counted::Reset));
    let reset = TallyCommand::Reset(Reset);
    assert_eq!([add(1).name(), reset.name()], ["Add", "Reset"]);
    let only = Only::One(Reset);
    assert_eq!(only.name(), "Reset");
    assert_eq!(
        Decide::<Tally>::decide(only, &Tally(4), &5),
        Ok(Counted::Reset),
        "a generic enum decides through its variant's type"
    );
    // An enum without commands decides nothing; it only has to compile.
    let _: fn(NoCommand) -> Result<Counted, OverTheLimit> = |never| never.decide(&Tally(0), &0);
    let _: fn(&NoCommand) -> &'static str = |never| never.name();
}

/// An enum of commands that only reports itself: `Command` on an enum does not need `Decide`.
#[derive(Command)]
enum Reported {
    Reset(Reset),
}

#[test]
fn a_command_enum_without_decide_still_reports_its_command() {
    let reported = Reported::Reset(Reset);
    assert_eq!(reported.name(), "Reset");
}

/// An enum of commands that only decides: `Decide` on an enum does not need `Command` (its variants may lack it).
#[derive(Decide)]
enum Silent {
    Reset(Silenced),
}

struct Silenced;

impl Decide<Tally> for Silenced {
    fn decide(self, _: &Tally, _: &u32) -> Result<Counted, OverTheLimit> {
        Ok(Counted::Reset)
    }
}

#[test]
fn a_decide_enum_without_command_decides_through_its_variant() {
    assert_eq!(
        Silent::Reset(Silenced).decide(&Tally(4), &5),
        Ok(Counted::Reset),
        "the decision needs no information about the command"
    );
}

/// What a task handler may be given besides its task: a port, by a trait object.
trait Clock: Send + Sync {
    fn now(&self) -> u64;
}

/// The handlers' dependency, by this type.
type Time = dyn Clock;

struct Fixed(u64);

impl Clock for Fixed {
    fn now(&self) -> u64 {
        self.0
    }
}

/// Stamps a refund with the time and the attempt, and asks for a retry with them as the reason.
#[task_handler]
async fn stamp_refund(refund: IssueRefund, clock: &Time, ctx: &TaskContext, prefix: &String) -> TaskResult {
    TaskResult::retry(format!(
        "{prefix} {} at {} on attempt {}",
        refund.tenant,
        clock.now(),
        ctx.attempt().number()
    ))
}

#[tokio::test]
async fn a_task_handler_function_is_a_handler_with_its_context_and_its_dependencies() {
    assert_eq!(
        <stamp_refund as TaskHandler<IssueRefund>>::DEPENDENCIES,
        [DependencyId::of::<Time>(), DependencyId::of::<String>()]
    );
    let refund = || IssueRefund {
        tenant: "acme".into(),
        amount: 80,
        r#type: 2,
    };
    let ctx = TaskContext::new(
        TaskAttempt::try_first(&refund(), json!({})).unwrap(),
        std::time::Duration::ZERO,
    );
    // Called as a function, with its dependencies by hand.
    assert_eq!(
        stamp_refund.call(refund(), &Fixed(7), &ctx, &"refund".to_owned()).await,
        TaskResult::retry("refund acme at 7 on attempt 1")
    );
    // Registered as a handler, with its dependencies from the assembly.
    let clock: std::sync::Arc<Time> = std::sync::Arc::new(Fixed(9));
    let dispatcher = TaskHandlers::new()
        .handler(stamp_refund)
        .provide(clock)
        .provide(std::sync::Arc::new("stamped".to_owned()))
        .build()
        .unwrap();
    let claim = TaskAttempt::try_first(&refund(), json!({})).unwrap();
    assert_eq!(
        dispatcher.dispatch(Arc::new(claim), std::time::Duration::ZERO).await,
        Ok(TaskResult::retry("stamped acme at 9 on attempt 1"))
    );
    // A context without the dependency: the handler fails the task and names it.
    let bare = TaskContext::new(
        TaskAttempt::try_first(&refund(), json!({})).unwrap(),
        std::time::Duration::ZERO,
    );
    assert_eq!(
        stamp_refund
            .handle(refund(), &bare, TaskCommand::new(bare.attempt(), Executors::default()))
            .await,
        TaskResult::fail(format!(
            "the dependency `{}` is not provided",
            DependencyId::of::<Time>().name()
        ))
    );
    assert_eq!(format!("{stamp_refund:?}"), "stamp_refund");
}

#[test]
fn assembly_refuses_a_task_handler_whose_dependency_nobody_provides() {
    let clock: std::sync::Arc<Time> = std::sync::Arc::new(Fixed(9));
    assert_eq!(
        TaskHandlers::new().handler(stamp_refund).provide(clock).build().err(),
        Some(TaskDispatcherError::MissingDependency {
            format: TaskFormat::of::<IssueRefund>(),
            dependency: DependencyId::of::<String>().name(),
        })
    );
}

/// Answers every command of a tally and records the aggregate and the command id it ran under.
#[derive(Default)]
struct RecordingTallies(Mutex<Vec<(String, CommandId)>>);

impl CommandExecutor<Tally> for RecordingTallies {
    async fn execute_with_metadata(
        &self,
        id: &String,
        command_id: CommandId,
        _: TallyCommand,
        _: CommandMetadata,
    ) -> Result<CommitReport<Tally>, CommandError<OverTheLimit>> {
        self.0.lock().unwrap().push((id.clone(), command_id));
        Ok(CommitReport::default())
    }
}

/// Resets the tally of the refund's tenant: the one command of the task.
#[task_handler]
async fn reset_tally(refund: IssueRefund, command: TaskCommand) -> TaskResult {
    let reset = TallyCommand::Reset(Reset);
    match command.execute::<Tally>(&refund.tenant, reset).await {
        Ok(_) => TaskResult::done(),
        Err(_) => TaskResult::retry("tally"),
    }
}

#[tokio::test]
async fn a_task_handler_function_with_a_command_runs_it_under_the_id_of_the_task() {
    assert_eq!(<reset_tally as TaskHandler<IssueRefund>>::DEPENDENCIES, []);
    let refund = || IssueRefund {
        tenant: "acme".into(),
        amount: 80,
        r#type: 2,
    };
    let tallies = Arc::new(RecordingTallies::default());
    let dispatcher = TaskHandlers::new()
        .handler(reset_tally)
        .executor::<Tally, _>(tallies.clone())
        .build()
        .unwrap();
    let claim = TaskAttempt::try_first(&refund(), json!({})).unwrap();
    let task_id = claim.task_id();
    assert_eq!(
        dispatcher.dispatch(Arc::new(claim), std::time::Duration::ZERO).await,
        Ok(TaskResult::done())
    );
    assert_eq!(*tallies.0.lock().unwrap(), [("acme".to_owned(), CommandId::from(task_id))]);
    // Called as a function, with the command of a test: no executor of the tally, so the command is not run.
    let attempt = TaskAttempt::try_first(&refund(), json!({})).unwrap();
    let command = TaskCommand::new(&attempt, Executors::default());
    assert_eq!(reset_tally.call(refund(), command).await, TaskResult::retry("tally"));
}

/// Aggregates under `#[aggregate(…)]` with the tests of their snapshot samples, as an application writes them: the
/// attribute gives the version of the state and requires the test, `tests::snapshot_sample` or the function of
/// `test = path`, which the harness runs as any other.
mod sampled {
    use super::{ConcertEvent, Noted, SeatBooked};
    use cqrsx_core::domain::{
        aggregate::{Aggregate, aggregate},
        command::Decide,
    };
    use serde::{Deserialize, Serialize};

    const HISTORY: &[(&str, i32, &str)] = &[("SeatBooked", 1, r#"{"seat":"B4"}"#), ("Noted", 1, r#"{"note":"late"}"#)];

    /// The one command of the halls and the stages: refused.
    struct Close;

    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Hall {
        seats: Vec<String>,
        notes: u32,
    }

    #[aggregate(name = "Hall", version = 3)]
    impl Aggregate for Hall {
        type Id = String;
        type Command = Close;
        type Event = ConcertEvent;
        type Rejection = std::fmt::Error;
        type Rules = ();

        fn apply(&mut self, event: ConcertEvent) {
            match event {
                ConcertEvent::SeatBooked(SeatBooked { seat }) => self.seats.push(seat),
                ConcertEvent::Noted(Noted { .. }) => self.notes += 1,
            }
        }
    }

    impl Decide<Hall> for Close {
        fn decide(self, _: &Hall, _: &()) -> Result<ConcertEvent, std::fmt::Error> {
            Err(std::fmt::Error)
        }
    }

    /// An aggregate whose test of the sample has a name of its own.
    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Stage {
        notes: Vec<String>,
    }

    #[aggregate(name = "Stage", version = 1, test = tests::stage_snapshot)]
    impl Aggregate for Stage {
        type Id = String;
        type Command = Close;
        type Event = ConcertEvent;
        type Rejection = std::fmt::Error;
        type Rules = ();

        fn apply(&mut self, event: ConcertEvent) {
            if let ConcertEvent::Noted(Noted { note }) = event {
                self.notes.push(note);
            }
        }
    }

    impl Decide<Stage> for Close {
        fn decide(self, _: &Stage, _: &()) -> Result<ConcertEvent, std::fmt::Error> {
            Err(std::fmt::Error)
        }
    }

    mod tests {
        use super::{HISTORY, Hall, Stage};
        use cqrsx_core::{domain::aggregate::Aggregate, testing::stored::assert_snapshot_sample};

        #[test]
        pub(super) fn snapshot_sample() {
            assert_eq!((Hall::TYPE, Hall::STATE_VERSION), ("Hall", 3));
            assert_snapshot_sample::<Hall>(3, HISTORY, r#"{"seats":["B4"],"notes":1}"#);
        }

        #[test]
        pub(super) fn stage_snapshot() {
            assert_eq!((Stage::TYPE, Stage::STATE_VERSION), ("Stage", 1));
            assert_snapshot_sample::<Stage>(1, HISTORY, r#"{"notes":["late"]}"#);
        }
    }
}

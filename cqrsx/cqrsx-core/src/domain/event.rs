use crate::domain::{aggregate::Aggregate, command::CommandId};
use chrono::{DateTime, Utc};
pub use cqrsx_macros::{Events, event};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::HashMap, fmt};

pub(crate) mod derived;

/// The events of one aggregate: an enum with one variant per kind of change, the type of [`Aggregate::Event`].
///
/// An event records a change that has already happened, so its name is in the past tense (`SeatBooked`,
/// `BookingCancelled`). Committed events are never changed: the aggregate's state is rebuilt from them, and a new
/// meaning is a new version of the event type, which names the version before it (see [`Event`]).
///
/// Each event reports the name and version stored with it. With one event type per variant
/// (`SeatBooked(SeatBooked)`), `#[derive(Events)]` implements this trait from the [`Event`] of each variant's type:
/// the journal stores the JSON of the variant's struct, and the format a stored event carries picks the variant. The
/// example below implements it by hand for variants with fields of their own; a value written by hand is stored
/// whole under the format it reports. Its own `decode` must name in [`FORMATS`](Self::FORMATS) every format it reads,
/// the one it writes included.
///
/// The bounds serve the framework: `Clone` because a commit applies the events to a snapshot and also returns them
/// in their envelopes, `Serialize` and `DeserializeOwned` for the journal, `PartialEq` and `Debug` for the checks
/// of the test tools.
///
/// # Examples
/// ```
/// use cqrsx_core::domain::event::Events;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// pub enum ConcertEvent {
///     SeatBooked { seat: String },
///     BookingCancelled { seat: String, refund: u32 },
/// }
///
/// impl Events for ConcertEvent {
///     fn event_type(&self) -> &'static str {
///         match self {
///             Self::SeatBooked { .. } => "SeatBooked",
///             Self::BookingCancelled { .. } => "BookingCancelled",
///         }
///     }
///
///     fn event_version(&self) -> i32 {
///         match self {
///             Self::SeatBooked { .. } => 1,
///             Self::BookingCancelled { .. } => 2,
///         }
///     }
/// }
///
/// let cancelled = ConcertEvent::BookingCancelled { seat: "B4".into(), refund: 80 };
/// assert_eq!((cancelled.event_type(), cancelled.event_version()), ("BookingCancelled", 2));
/// ```
pub trait Events: Serialize + DeserializeOwned + Clone + PartialEq + fmt::Debug + Sync + Send {
    /// Every stored format the type reads; empty for a type that does not list them. The build compares the stored
    /// formats of a journal with this list; an empty list is not compared (see
    /// [`check_formats`](crate::journal::check::check_formats)).
    const FORMATS: &'static [EventFormat<'static>] = &[];
    /// The stored name of this event's kind: the same `&'static str` for every event of the kind, so decoding checks
    /// a stored event against it without allocating.
    fn event_type(&self) -> &'static str;
    /// The stored version of the event's kind: a positive number, 1 for the first; a constant as well.
    fn event_version(&self) -> i32;
    /// The JSON the journal stores for the event. By default the value whole, as serde writes it.
    fn encode(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(self)
    }
    /// The event stored as `format` with `payload` in the envelope `stored`. By default the value whole, and its own
    /// type and version must be the stored ones.
    fn decode(format: EventFormat<'_>, payload: &str, stored: &Stored<'_>) -> Result<Self, DecodeError> {
        let _ = stored; // a value stored whole has no steps to give the envelope to
        let event: Self = serde_json::from_str(payload).map_err(|source| payload_error(format, source))?;
        if format.event_type != event.event_type() || format.event_version != event.event_version() {
            return Err(DecodeError::unknown(format));
        }
        Ok(event)
    }
}

/// Why a stored event did not become an event of the code.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// No event type reads the format: an unknown type, a version newer than the code, a removed version.
    #[error("no event type reads the format {event_type} v{event_version}")]
    UnknownFormat { event_type: String, event_version: i32 },
    /// The payload does not decode as the format it is stored under.
    #[error("the payload of {event_type} v{event_version} does not decode: {source}")]
    Payload {
        event_type: String,
        event_version: i32,
        #[source]
        source: serde_json::Error,
    },
    /// An `Events` written by hand decoded a format it does not list: the format of a snapshot would not know of it.
    #[error("the events decode the format {event_type} v{event_version} and do not list it in `FORMATS`")]
    Unlisted { event_type: String, event_version: i32 },
    /// The application's code (a step, a `Deserialize`, a `decode` written by hand) panicked while the event was
    /// decoded.
    #[error("the decoding of {event_type} v{event_version} panicked")]
    Panicked { event_type: String, event_version: i32 },
}

impl DecodeError {
    /// The word of the failure in a log line: `unknown_format`, `payload`, `unlisted_format` or `panic`. A fixed
    /// set, never the text of the cause.
    pub fn kind(&self) -> &'static str {
        match self {
            Self::UnknownFormat { .. } => "unknown_format",
            Self::Payload { .. } => "payload",
            Self::Unlisted { .. } => "unlisted_format",
            Self::Panicked { .. } => "panic",
        }
    }

    /// The stored format the failure is about.
    pub fn format(&self) -> EventFormat<'_> {
        match self {
            Self::UnknownFormat {
                event_type,
                event_version,
            }
            | Self::Payload {
                event_type,
                event_version,
                ..
            }
            | Self::Unlisted {
                event_type,
                event_version,
            }
            | Self::Panicked {
                event_type,
                event_version,
            } => EventFormat {
                event_type,
                event_version: *event_version,
            },
        }
    }

    /// The refusal of a format no event type reads.
    pub fn unknown(format: EventFormat<'_>) -> Self {
        Self::UnknownFormat {
            event_type: format.event_type.to_owned(),
            event_version: format.event_version,
        }
    }
}

pub(crate) fn payload_error(format: EventFormat<'_>, source: serde_json::Error) -> DecodeError {
    DecodeError::Payload {
        event_type: format.event_type.to_owned(),
        event_version: format.event_version,
        source,
    }
}

/// What a step may read besides the previous version: the envelope of the stored event, as the journal holds it.
///
/// ```
/// use chrono::Utc;
/// use cqrsx_core::domain::{command::CommandId, event::Stored};
/// use std::collections::HashMap;
///
/// let metadata = HashMap::from([("shift".to_owned(), "night".to_owned())]);
/// let command_id = CommandId::generate();
/// let stored = Stored {
///     aggregate_id: "hall-1",
///     sequence: 3,
///     command_id,
///     correlation_id: command_id,
///     recorded_at: Utc::now(),
///     metadata: &metadata,
/// };
/// assert_eq!(stored.metadata.get("shift").map(String::as_str), Some("night"));
/// ```
#[derive(Clone, Copy, Debug)]
pub struct Stored<'a> {
    /// The id of the aggregate the event belongs to.
    pub aggregate_id: &'a str,
    /// The event's place in its aggregate's history, from 1.
    pub sequence: usize,
    /// The id of the command that committed the event.
    pub command_id: CommandId,
    /// The id of the first command of the chain the command belongs to.
    pub correlation_id: CommandId,
    /// When the attempt that committed the event wrote it.
    pub recorded_at: DateTime<Utc>,
    /// The application's metadata of the event.
    pub metadata: &'a HashMap<String, String>,
}

/// One step of a chain of versions: the event of the next version from the event of the previous one. It is total: it
/// gives an event for every stored value. Every `From<Previous>` is a step; a step that needs the envelope of the
/// stored event implements this trait itself. The step of one pair of versions is written once, one way or the other.
///
/// A `DoorsClosed` of version 2 takes the time the doors closed from the envelope of the version 1 event, which has
/// no such value:
///
/// ```
/// use chrono::{DateTime, Utc};
/// use cqrsx_core::domain::{
///     command::CommandId,
///     event::{Event, EventFormat, Step, Stored, event},
/// };
/// use serde::{Deserialize, Serialize};
/// use std::collections::HashMap;
///
/// #[derive(Clone, Debug, PartialEq, Deserialize)]
/// #[event(name = "DoorsClosed", version = 1)]
/// pub struct DoorsClosedV1 {
///     pub by: String,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "DoorsClosed", version = 2, previous = DoorsClosedV1)]
/// pub struct DoorsClosed {
///     pub by: String,
///     pub closed_at: DateTime<Utc>,
/// }
///
/// impl Step<DoorsClosedV1> for DoorsClosed {
///     fn step(v1: DoorsClosedV1, stored: &Stored<'_>) -> Self {
///         Self { by: v1.by, closed_at: stored.recorded_at }
///     }
/// }
///
/// let recorded_at = Utc::now();
/// let metadata = HashMap::new();
/// let command_id = CommandId::generate();
/// let stored = Stored {
///     aggregate_id: "hall-1",
///     sequence: 1,
///     command_id,
///     correlation_id: command_id,
///     recorded_at,
///     metadata: &metadata,
/// };
/// let format = EventFormat { event_type: "DoorsClosed", event_version: 1 };
/// let closed = DoorsClosed::decode(format, r#"{"by":"anna"}"#, &stored).unwrap();
/// assert_eq!(closed, DoorsClosed { by: "anna".into(), closed_at: recorded_at });
/// ```
#[diagnostic::on_unimplemented(
    message = "the step from `{P}` to `{Self}` is not written",
    label = "`{Self}` names `{P}` as its previous version",
    note = "write `impl From<{P}> for {Self}`; a step that reads the envelope of the stored event implements `Step<{P}>` itself"
)]
pub trait Step<P>: Sized {
    /// The event of the next version, from the event of the previous one and the envelope it was stored in.
    fn step(previous: P, stored: &Stored<'_>) -> Self;
}

impl<P, E: From<P>> Step<P> for E {
    fn step(previous: P, _: &Stored<'_>) -> Self {
        E::from(previous)
    }
}

/// The stored name and version of one event type and how it reads every stored format of its chain: what
/// `#[event(name = "…", version = N)]` writes for its type and, for a later version, with `previous = Type`.
///
/// Both are stored with every event of the type (`event_type`, `event_version`) and read back by
/// [`decode`](Self::decode), so a published name and version never change: a new meaning is a new version. An
/// aggregate's enum of events takes them from the type of each variant with `#[derive(Events)]`, which implements
/// [`Events`]; the journal stores the JSON of the variant's struct, without the tag of the enum.
///
/// ```
/// use cqrsx_core::domain::event::{Event, Events, event};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked", version = 1)]
/// pub struct SeatBooked {
///     pub seat: String,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "BookingCancelled", version = 1)]
/// pub struct BookingCancelled {
///     pub seat: String,
///     pub refund: u32,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
/// #[serde(tag = "type")]
/// pub enum ConcertEvent {
///     SeatBooked(SeatBooked),
///     BookingCancelled(BookingCancelled),
/// }
///
/// assert_eq!((SeatBooked::TYPE, SeatBooked::VERSION), ("SeatBooked", 1));
/// let cancelled = ConcertEvent::BookingCancelled(BookingCancelled { seat: "B4".into(), refund: 80 });
/// assert_eq!(cancelled.event_type(), "BookingCancelled");
/// assert_eq!(cancelled.event_version(), 1);
/// assert_eq!(cancelled.encode().unwrap(), r#"{"seat":"B4","refund":80}"#);
/// let booked = ConcertEvent::SeatBooked(SeatBooked { seat: "B4".into() });
/// assert_eq!((booked.event_type(), booked.event_version()), ("SeatBooked", 1));
/// ```
///
/// Every variant carries one event type, so a variant with fields of its own does not compile:
///
/// ```compile_fail
/// # use cqrsx_core::domain::event::{Events, event};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBooked {
/// #     pub seat: String,
/// # }
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
/// pub enum ConcertEvent {
///     SeatBooked(SeatBooked),
///     BookingCancelled { seat: String, refund: u32 },
/// }
/// ```
///
/// Nor does a variant whose type has no stored name and version, so a new event never takes the
/// version of its neighbour:
///
/// ```compile_fail
/// # use cqrsx_core::domain::event::{Events, event};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBooked {
/// #     pub seat: String,
/// # }
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// pub struct BookingCancelled {
///     pub seat: String,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
/// pub enum ConcertEvent {
///     SeatBooked(SeatBooked),
///     BookingCancelled(BookingCancelled),
/// }
/// ```
///
/// And the attribute needs both its name and its version:
///
/// ```compile_fail
/// # use cqrsx_core::domain::event::event;
/// # use serde::{Deserialize, Serialize};
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked")]
/// pub struct SeatBooked {
///     pub seat: String,
/// }
/// ```
///
/// # A later version names the one before it
///
/// The previous version stays as a struct of its own that no longer changes; the current one names it with
/// `previous = Type`, and the step between the two is a `From` (or a [`Step`] that reads the envelope of the stored
/// event). An event stored as any version of the chain reads as the current one:
///
/// ```
/// use cqrsx_core::domain::event::event;
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Debug, PartialEq, Deserialize)]
/// #[event(name = "SeatBooked", version = 1)]
/// pub struct SeatBookedV1 {
///     pub seat: String,
///     pub price: u32,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
/// pub struct SeatBooked {
///     pub seat: String,
///     pub price_cents: u64,
/// }
///
/// impl From<SeatBookedV1> for SeatBooked {
///     fn from(v1: SeatBookedV1) -> Self {
///         Self { seat: v1.seat, price_cents: u64::from(v1.price) * 100 }
///     }
/// }
/// ```
///
/// The chain is checked when the application compiles. A version that is not exactly one more than the one it names
/// does not compile: the previous version of an event is exactly one less. A skipped version:
///
/// ```compile_fail,E0080
/// # use cqrsx_core::domain::event::event;
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBookedV1 {
/// #     pub seat: String,
/// #     pub price: u32,
/// # }
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked", version = 3, previous = SeatBookedV1)]
/// pub struct SeatBooked {
///     pub seat: String,
///     pub price_cents: u64,
/// }
/// # impl From<SeatBookedV1> for SeatBooked {
/// #     fn from(v1: SeatBookedV1) -> Self {
/// #         Self { seat: v1.seat, price_cents: u64::from(v1.price) * 100 }
/// #     }
/// # }
/// ```
///
/// The same number as the previous version, which is no step either (the previous version of an event is exactly one
/// less):
///
/// ```compile_fail,E0080
/// # use cqrsx_core::domain::event::event;
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBookedV1 {
/// #     pub seat: String,
/// #     pub price: u32,
/// # }
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked", version = 1, previous = SeatBookedV1)]
/// pub struct SeatBooked {
///     pub seat: String,
///     pub price_cents: u64,
/// }
/// # impl From<SeatBookedV1> for SeatBooked {
/// #     fn from(v1: SeatBookedV1) -> Self {
/// #         Self { seat: v1.seat, price_cents: u64::from(v1.price) * 100 }
/// #     }
/// # }
/// ```
///
/// A step that is not written (the step from `SeatBookedV1` to `SeatBooked` is not written):
///
/// ```compile_fail,E0277
/// # use cqrsx_core::domain::event::event;
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBookedV1 {
/// #     pub seat: String,
/// #     pub price: u32,
/// # }
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
/// pub struct SeatBooked {
///     pub seat: String,
///     pub price_cents: u64,
/// }
/// ```
///
/// A step that can refuse is no step: a step is total, so `TryFrom` does not stand for `From` (the step from
/// `SeatBookedV1` to `SeatBooked` is not written):
///
/// ```compile_fail,E0277
/// # use cqrsx_core::domain::event::event;
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBookedV1 {
/// #     pub seat: String,
/// #     pub price: u32,
/// # }
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
/// # pub struct SeatBooked {
/// #     pub seat: String,
/// #     pub price_cents: u64,
/// # }
/// impl TryFrom<SeatBookedV1> for SeatBooked {
///     type Error = String;
///     fn try_from(v1: SeatBookedV1) -> Result<Self, String> {
///         Ok(Self { seat: v1.seat, price_cents: u64::from(v1.price) * 100 })
///     }
/// }
/// ```
///
/// The step of one pair of versions written twice, as a `From` and as a `Step`:
///
/// ```compile_fail,E0119
/// # use cqrsx_core::domain::event::{Step, Stored, event};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBookedV1 {
/// #     pub seat: String,
/// #     pub price: u32,
/// # }
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
/// # pub struct SeatBooked {
/// #     pub seat: String,
/// #     pub price_cents: u64,
/// # }
/// # impl From<SeatBookedV1> for SeatBooked {
/// #     fn from(v1: SeatBookedV1) -> Self {
/// #         Self { seat: v1.seat, price_cents: u64::from(v1.price) * 100 }
/// #     }
/// # }
/// impl Step<SeatBookedV1> for SeatBooked {
///     fn step(v1: SeatBookedV1, _: &Stored<'_>) -> Self {
///         Self { seat: v1.seat, price_cents: 0 }
///     }
/// }
/// ```
///
/// The first version of an event is 1. This one compiles:
///
/// ```
/// # use cqrsx_core::domain::event::event;
/// # use serde::{Deserialize, Serialize};
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatMoved", version = 1)]
/// pub struct SeatMoved {
///     pub seat: String,
/// }
/// ```
///
/// and this one, a first version that is 2, does not (the first version of an event is 1):
///
/// ```compile_fail,E0080
/// # use cqrsx_core::domain::event::event;
/// # use serde::{Deserialize, Serialize};
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatMoved", version = 2)]
/// pub struct SeatMoved {
///     pub seat: String,
/// }
/// ```
///
/// Two events of one enum must not be stored under the same name and version. Here the second event starts its own
/// chain, and the enum compiles:
///
/// ```
/// # use cqrsx_core::domain::event::{Events, event};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBookedV1 {
/// #     pub seat: String,
/// # }
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
/// # pub struct SeatBooked {
/// #     pub seat: String,
/// # }
/// # impl From<SeatBookedV1> for SeatBooked {
/// #     fn from(v1: SeatBookedV1) -> Self {
/// #         Self { seat: v1.seat }
/// #     }
/// # }
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatMoved", version = 1)]
/// pub struct SeatMoved {
///     pub seat: String,
/// }
/// # impl From<SeatBookedV1> for SeatMoved {
/// #     fn from(v1: SeatBookedV1) -> Self {
/// #         Self { seat: v1.seat }
/// #     }
/// # }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
/// pub enum ConcertEvent {
///     SeatBooked(SeatBooked),
///     SeatMoved(SeatMoved),
/// }
/// ```
///
/// Here the second event is a later version that names `SeatBookedV1` as well, so both read the format
/// `SeatBooked` v1 (two events of the enum are stored under one name and version):
///
/// ```compile_fail,E0080
/// # use cqrsx_core::domain::event::{Events, event};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Deserialize)]
/// # #[event(name = "SeatBooked", version = 1)]
/// # pub struct SeatBookedV1 {
/// #     pub seat: String,
/// # }
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # #[event(name = "SeatBooked", version = 2, previous = SeatBookedV1)]
/// # pub struct SeatBooked {
/// #     pub seat: String,
/// # }
/// # impl From<SeatBookedV1> for SeatBooked {
/// #     fn from(v1: SeatBookedV1) -> Self {
/// #         Self { seat: v1.seat }
/// #     }
/// # }
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// #[event(name = "SeatMoved", version = 2, previous = SeatBookedV1)]
/// pub struct SeatMoved {
///     pub seat: String,
/// }
/// # impl From<SeatBookedV1> for SeatMoved {
/// #     fn from(v1: SeatBookedV1) -> Self {
/// #         Self { seat: v1.seat }
/// #     }
/// # }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Events)]
/// pub enum ConcertEvent {
///     SeatBooked(SeatBooked),
///     SeatMoved(SeatMoved),
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` has no stored event name and version",
    label = "not an event type",
    note = "put `#[event(name = \"…\", version = N)]` of `cqrsx_core::domain::event` on it"
)]
pub trait Event: Sized {
    /// The name stored with every event of the type: `event_type`.
    const TYPE: &'static str;
    /// The version stored with every event of the type: `event_version`; a positive number, 1 for the first.
    const VERSION: i32;
    /// Every stored format the type reads: those of its previous versions, oldest first, then its own.
    const FORMATS: &'static [EventFormat<'static>];
    /// The event stored as `format` with `payload` in the envelope `stored`, in this type's form: decoded once as the
    /// version it was written in, then brought up one [`Step`] at a time.
    fn decode(format: EventFormat<'_>, payload: &str, stored: &Stored<'_>) -> Result<Self, DecodeError>;
}

/// The type and the version of a stored event, side by side so that the two cannot be swapped: what
/// [`SerializedEvent::format`](crate::journal::serialized_event::SerializedEvent::format) returns and
/// [`Events::decode`] reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EventFormat<'a> {
    pub event_type: &'a str,
    pub event_version: i32,
}

/// A committed event with its place in the journal and the data of the command that wrote it: what a commit
/// returns and what event handlers receive.
///
/// [`Aggregate::TYPE`], `aggregate_id` and `sequence` identify an event: no two events of a journal share all three.
/// `command_id`, `correlation_id` and `recorded_at` are the framework's data of the event; `metadata` is the
/// application's. `Clone`, `Debug` and `PartialEq` need only the event's, not the aggregate's.
pub struct EventEnvelope<A>
where
    A: Aggregate,
{
    /// The aggregate the event belongs to.
    pub aggregate_id: String,
    /// The position of the event in its aggregate's stream, from 1.
    pub sequence: usize,
    /// The id of the command that committed the event.
    pub command_id: CommandId,
    /// The id of the first command of the chain the command belongs to; equal to `command_id` for a command that
    /// starts one.
    pub correlation_id: CommandId,
    /// When the attempt that committed the event wrote it, in whole microseconds.
    pub recorded_at: DateTime<Utc>,
    /// The event itself.
    pub payload: A::Event,
    /// The application's metadata, given with the command; the framework does not read it.
    pub metadata: HashMap<String, String>,
}

impl<A: Aggregate> Clone for EventEnvelope<A> {
    fn clone(&self) -> Self {
        Self {
            aggregate_id: self.aggregate_id.clone(),
            sequence: self.sequence,
            command_id: self.command_id,
            correlation_id: self.correlation_id,
            recorded_at: self.recorded_at,
            payload: self.payload.clone(),
            metadata: self.metadata.clone(),
        }
    }
}

impl<A: Aggregate> fmt::Debug for EventEnvelope<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventEnvelope")
            .field("aggregate_id", &self.aggregate_id)
            .field("sequence", &self.sequence)
            .field("command_id", &self.command_id)
            .field("correlation_id", &self.correlation_id)
            .field("recorded_at", &self.recorded_at)
            .field("payload", &self.payload)
            .field("metadata", &self.metadata)
            .finish()
    }
}

impl<A: Aggregate> PartialEq for EventEnvelope<A> {
    fn eq(&self, other: &Self) -> bool {
        (
            &self.aggregate_id,
            self.sequence,
            self.command_id,
            self.correlation_id,
            self.recorded_at,
            &self.payload,
            &self.metadata,
        ) == (
            &other.aggregate_id,
            other.sequence,
            other.command_id,
            other.correlation_id,
            other.recorded_at,
            &other.payload,
            &other.metadata,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_decode_error_names_its_kind_and_its_format() {
        let bad_json = || serde_json::from_str::<u8>("x").unwrap_err();
        let failures = [
            (
                DecodeError::UnknownFormat {
                    event_type: "seat".into(),
                    event_version: 3,
                },
                "unknown_format",
                "no event type reads the format seat v3".to_owned(),
            ),
            (
                DecodeError::Payload {
                    event_type: "seat".into(),
                    event_version: 3,
                    source: bad_json(),
                },
                "payload",
                format!("the payload of seat v3 does not decode: {}", bad_json()),
            ),
            (
                DecodeError::Unlisted {
                    event_type: "seat".into(),
                    event_version: 3,
                },
                "unlisted_format",
                "the events decode the format seat v3 and do not list it in `FORMATS`".to_owned(),
            ),
            (
                DecodeError::Panicked {
                    event_type: "seat".into(),
                    event_version: 3,
                },
                "panic",
                "the decoding of seat v3 panicked".to_owned(),
            ),
        ];
        for (error, kind, text) in failures {
            assert_eq!(error.kind(), kind);
            assert_eq!(
                error.format(),
                EventFormat {
                    event_type: "seat",
                    event_version: 3
                }
            );
            assert_eq!(error.to_string(), text);
        }
    }
}

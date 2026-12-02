use crate::domain::{aggregate::Aggregate, command::CommandId};
use chrono::{DateTime, Utc};
pub use cqrsx_macros::{Event, Events};
use serde::{Serialize, de::DeserializeOwned};
use std::{collections::HashMap, fmt};

/// The events of one aggregate: an enum with one variant per kind of change, the type of [`Aggregate::Event`].
///
/// An event records a change that has already happened, so its name is in the past tense (`SeatBooked`,
/// `BookingCancelled`). Committed events are never changed: the aggregate's state is rebuilt from them, and a new
/// meaning is a new version that an upcaster reads.
///
/// Each event reports the name and version stored with it. With one event type per variant
/// (`SeatBooked(SeatBooked)`), `#[derive(Events)]` implements this trait from the [`Event`] of each variant's type;
/// the example below implements it by hand for variants with fields of their own.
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
    /// The stored name of this event's kind, which upcasters match on: the same `&'static str` for every event of the
    /// kind, so decoding checks a stored event against it without allocating.
    fn event_type(&self) -> &'static str;
    /// The stored version of the event's kind: a positive number, 1 for the first, which tells an upcaster whether the
    /// payload has the current shape; a constant as well.
    fn event_version(&self) -> i32;
}

/// The stored name and version of one event type, what `#[derive(Event)]` writes from its
/// `#[event(name = "…", version = N)]`.
///
/// Both are stored with every event of the type (`event_type`, `event_version`) and read back by the
/// upcasters, so a published name and version never change: a new meaning is a new version. An
/// aggregate's enum of events takes them from the type of each variant with `#[derive(Events)]`,
/// which implements [`Events`].
///
/// ```
/// use cqrsx_core::domain::event::{Event, Events};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Event)]
/// #[event(name = "SeatBooked", version = 1)]
/// pub struct SeatBooked {
///     pub seat: String,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Event)]
/// #[event(name = "BookingCancelled", version = 2)]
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
/// assert_eq!(cancelled.event_version(), 2);
/// let booked = ConcertEvent::SeatBooked(SeatBooked { seat: "B4".into() });
/// assert_eq!((booked.event_type(), booked.event_version()), ("SeatBooked", 1));
/// ```
///
/// Every variant carries one event type, so a variant with fields of its own does not compile:
///
/// ```compile_fail
/// # use cqrsx_core::domain::event::{Event, Events};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Event)]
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
/// # use cqrsx_core::domain::event::{Event, Events};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Event)]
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
/// And `Event` needs its attribute:
///
/// ```compile_fail
/// # use cqrsx_core::domain::event::Event;
/// # use serde::{Deserialize, Serialize};
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize, Event)]
/// pub struct SeatBooked {
///     pub seat: String,
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` has no stored event name and version",
    label = "not an event type",
    note = "derive `cqrsx_core::domain::event::Event` on it, with `#[event(name = \"…\", version = N)]`"
)]
pub trait Event {
    /// The name stored with every event of the type: `event_type`.
    const TYPE: &'static str;
    /// The version stored with every event of the type: `event_version`; a positive number, 1 for the first.
    const VERSION: i32;
}

/// The type and the version of a stored event, side by side so that the two cannot be swapped: what
/// [`SerializedEvent::format`](crate::journal::serialized_event::SerializedEvent::format) returns and an
/// [`EventUpcaster`](crate::journal::upcaster::EventUpcaster) decides on.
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

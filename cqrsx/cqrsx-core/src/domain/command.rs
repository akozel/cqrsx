//! What a command is to the domain: its id ([`CommandId`]), what is known of it ([`Command`], [`Label`]) and how it
//! decides ([`Decide`]).
use crate::domain::aggregate::Aggregate;
pub use cqrsx_macros::{Command, Decide};
use serde::{Deserialize, Serialize};
use std::{fmt, str::FromStr};
use uuid::Uuid;

/// The id of a command. The caller gives it with the command, every event the command commits stores it, and the tasks
/// of the command derive their ids from it. [`generate`](Self::generate) makes one for an entry point that was not
/// given an id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct CommandId(Uuid);

impl CommandId {
    /// A new time-ordered id (UUID v7).
    #[must_use]
    pub fn generate() -> Self {
        Self(Uuid::now_v7())
    }
}

impl From<Uuid> for CommandId {
    fn from(id: Uuid) -> Self {
        Self(id)
    }
}

impl From<CommandId> for Uuid {
    fn from(id: CommandId) -> Self {
        id.0
    }
}

impl FromStr for CommandId {
    type Err = uuid::Error;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        Uuid::parse_str(text).map(Self)
    }
}

impl fmt::Display for CommandId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

/// What is known of a command besides its decision: what an observer reports it by. `#[derive(Command)]` implements it
/// on a command type and on the aggregate's enum of commands, by the variant's type; the core does not read it. A command
/// does not know its own id ([`CommandId`]): the entry point gives it when it starts the chain.
///
/// - [`name`](Self::name): the command type's name, `"CancelBooking"`.
/// - [`labels`](Self::labels): the fields marked `#[label]`, in field order, each as its name and its `Display`; what
///   an activity feed shows and filters a command by.
///
/// ```
/// use cqrsx_core::domain::command::{Command, Decide, Label};
///
/// #[derive(Command)]
/// struct CancelBooking {
///     seat: String,
///     #[label]
///     fan_id: String,
///     #[label]
///     reason: u8,
/// }
///
/// #[derive(Command)]
/// struct AnnounceConcert {
///     artist: String,
/// }
///
/// let cancel = CancelBooking { seat: "B4".into(), fan_id: "fox".into(), reason: 2 };
/// assert_eq!(cancel.name(), "CancelBooking");
/// assert_eq!(
///     cancel.labels(),
///     [
///         Label { name: "fan_id", value: "fox".to_owned() },
///         Label { name: "reason", value: "2".to_owned() },
///     ]
/// );
/// let announce = AnnounceConcert { artist: "Radiohead".into() };
/// assert_eq!((announce.name(), announce.labels()), ("AnnounceConcert", vec![]));
/// ```
///
/// On an enum of commands the derive delegates to the variants, so the attributes belong to their structs:
///
/// ```compile_fail
/// #[derive(cqrsx_core::domain::command::Command)]
/// struct BookSeat;
/// #[derive(cqrsx_core::domain::command::Command)]
/// enum ConcertCommand {
///     BookSeat(#[label] BookSeat),
/// }
/// ```
pub trait Command {
    /// The name of the command's type.
    fn name(&self) -> &'static str;

    /// The labels of the command in field order (`#[label]`); none by default.
    fn labels(&self) -> Vec<Label> {
        Vec::new()
    }
}

/// A labelled field of a command (`#[label]`): its name and its value as its `Display` writes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Label {
    pub name: &'static str,
    pub value: String,
}

/// The rules of a command: what it decides on the committed state of its aggregate `A`, with the aggregate's
/// [`Rules`](Aggregate::Rules).
///
/// A decision is pure and synchronous: no I/O, no clock, no randomness. It runs under the aggregate's lock, and
/// a conflict with another process makes the executor load the aggregate again and decide again on the fresh
/// state, so the same command on the same state must decide the same. Data from outside comes in the command.
///
/// It decides one event or a rejection (decision D-02: the event, its snapshot and its tasks commit in one
/// statement). A rejection is an outcome, not a failure: nothing is written, and the executor answers with the
/// aggregate's error. The event is applied with [`Aggregate::apply`] when the history is loaded, so the
/// decision reads the state and never changes it.
///
/// Each command type decides in its own file; the aggregate's enum of commands, one command type per variant,
/// routes every variant to its type's decision with `#[derive(Decide)]` (and reports it with `#[derive(Command)]`), which is what
/// `type Command` of the aggregate names:
///
/// ```
/// use cqrsx_core::{
///     domain::{aggregate::Aggregate, command::{Command, Decide}, event::Events},
/// };
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Debug, Default, Serialize, Deserialize)]
/// struct Shelf {
///     items: Vec<String>,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// enum ShelfEvent {
///     Put(String),
///     Taken(String),
/// }
///
/// impl Events for ShelfEvent {
///     fn event_type(&self) -> &'static str {
///         match self {
///             Self::Put(_) => "put",
///             Self::Taken(_) => "taken",
///         }
///     }
///     fn event_version(&self) -> &'static str {
///         "1"
///     }
/// }
///
/// #[derive(Debug, PartialEq, thiserror::Error)]
/// enum ShelfError {
///     #[error("the shelf is full")]
///     Full,
///     #[error("{0} is not on the shelf")]
///     Missing(String),
/// }
///
/// /// What the rules depend on: the capacity of the shelf.
/// struct Capacity(usize);
///
/// impl Aggregate for Shelf {
///     const TYPE: &'static str = "shelf";
///     type Id = String;
///     type Command = ShelfCommand;
///     type Event = ShelfEvent;
///     type Rejection = ShelfError;
///     type Rules = Capacity;
///
///     fn apply(&mut self, event: ShelfEvent) {
///         match event {
///             ShelfEvent::Put(item) => self.items.push(item),
///             ShelfEvent::Taken(item) => self.items.retain(|kept| *kept != item),
///         }
///     }
/// }
///
/// #[derive(Command)]
/// struct Put {
///     item: String,
/// }
///
/// impl Decide<Shelf> for Put {
///     fn decide(self, shelf: &Shelf, capacity: &Capacity) -> Result<ShelfEvent, ShelfError> {
///         if shelf.items.len() >= capacity.0 {
///             return Err(ShelfError::Full);
///         }
///         Ok(ShelfEvent::Put(self.item))
///     }
/// }
///
/// #[derive(Command)]
/// struct Take {
///     item: String,
/// }
///
/// impl Decide<Shelf> for Take {
///     fn decide(self, shelf: &Shelf, _: &Capacity) -> Result<ShelfEvent, ShelfError> {
///         if !shelf.items.contains(&self.item) {
///             return Err(ShelfError::Missing(self.item));
///         }
///         Ok(ShelfEvent::Taken(self.item))
///     }
/// }
///
/// /// The commands of the shelf: the derive routes each to its own `decide`.
/// #[derive(Command, Decide)]
/// enum ShelfCommand {
///     Put(Put),
///     Take(Take),
/// }
///
/// // The decision reads the state the history folds into: a jam on the shelf of one.
/// let mut shelf = Shelf::default();
/// shelf.apply(ShelfEvent::Put("jam".into()));
/// assert_eq!(
///     ShelfCommand::Put(Put { item: "tea".into() }).decide(&shelf, &Capacity(1)),
///     Err(ShelfError::Full)
/// );
/// assert_eq!(
///     ShelfCommand::Take(Take { item: "jam".into() }).decide(&shelf, &Capacity(1)),
///     Ok(ShelfEvent::Taken("jam".into()))
/// );
/// ```
///
/// Every variant carries one command type, and a struct variant does not compile:
///
/// ```compile_fail
/// #[derive(cqrsx_core::domain::command::Decide)]
/// enum ShelfCommand {
///     Put { item: String },
/// }
/// ```
///
/// `Decide` goes on an enum; a struct writes `Decide<A>` by hand:
///
/// ```compile_fail
/// #[derive(cqrsx_core::domain::command::Decide)]
/// struct PutOne;
/// ```
///
/// Nor does a variant whose type does not decide the aggregate (`Take` decides nothing here):
///
/// ```compile_fail
/// use cqrsx_core::domain::{aggregate::Aggregate, command::{Command, Decide}, event::Events};
/// use serde::{Deserialize, Serialize};
///
/// #[derive(Default, Serialize, Deserialize)]
/// struct Shelf;
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// struct Put;
/// impl Events for Put {
///     fn event_type(&self) -> &'static str { "put" }
///     fn event_version(&self) -> &'static str { "1" }
/// }
/// #[derive(Debug, thiserror::Error)]
/// #[error("full")]
/// struct Full;
/// impl Aggregate for Shelf {
///     const TYPE: &'static str = "shelf";
///     type Id = String;
///     type Command = ShelfCommand;
///     type Event = Put;
///     type Rejection = Full;
///     type Rules = ();
///     fn apply(&mut self, _: Put) {}
/// }
/// #[derive(Command)]
/// struct PutOne;
/// impl Decide<Shelf> for PutOne {
///     fn decide(self, _: &Shelf, _: &()) -> Result<Put, Full> { Ok(Put) }
/// }
/// #[derive(Command)]
/// struct Take;
/// #[derive(Command, Decide)]
/// enum ShelfCommand {
///     Put(PutOne),
///     Take(Take),
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` does not decide the commands of `{A}`",
    label = "no `Decide<{A}>` for this type",
    note = "implement `Decide<{A}>` for it, or `#[derive(Command, Decide)]` on an enum of command types that do"
)]
pub trait Decide<A: Aggregate>: Sized {
    /// The event this command decides on `state`, the committed state of its aggregate, or the rejection.
    fn decide(self, state: &A, rules: &A::Rules) -> Result<A::Event, A::Rejection>;
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_generated_command_id_is_a_version_7_uuid_and_differs_each_time() {
        let (first, second) = (CommandId::generate(), CommandId::generate());
        assert_eq!(Uuid::from(first).get_version_num(), 7);
        assert_ne!(first, second);
    }

    #[test]
    fn a_command_id_converts_to_and_from_a_uuid() {
        let uuid = Uuid::now_v7();
        assert_eq!(Uuid::from(CommandId::from(uuid)), uuid);
    }

    #[test]
    fn a_command_id_displays_as_its_uuid_and_parses_back() {
        let id = CommandId::generate();
        assert_eq!(id.to_string(), Uuid::from(id).to_string());
        assert_eq!(id.to_string().parse::<CommandId>(), Ok(id));
        assert!("not-a-uuid".parse::<CommandId>().is_err());
    }

    #[test]
    fn a_command_id_serializes_as_the_uuid_string() {
        let id = CommandId::generate();
        let value = serde_json::to_value(id).unwrap();
        assert_eq!(value, json!(Uuid::from(id).to_string()));
        assert_eq!(serde_json::from_value::<CommandId>(value).unwrap(), id);
    }

    /// Derived inside the core itself: `extern crate self as cqrsx_core` lets the expansion's `::cqrsx_core` paths resolve here.
    #[derive(crate::domain::command::Command)]
    struct Ping;

    #[test]
    fn a_command_info_derived_inside_the_core_has_no_labels_unless_it_says_so() {
        assert_eq!((Ping.name(), Ping.labels()), ("Ping", vec![]));
    }
}

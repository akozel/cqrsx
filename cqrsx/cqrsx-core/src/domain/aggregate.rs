use crate::domain::{command::Decide, event::Events};
pub use cqrsx_macros::aggregate;
use serde::{Serialize, de::DeserializeOwned};
use std::{fmt, hash::Hash, str::FromStr};

/// The consistency boundary of the domain: the state that commands decide on one at a time, rebuilt from the
/// aggregate's own events.
///
/// The aggregate holds the state and how every event changes it ([`apply`](Self::apply)). The rules are the
/// commands': every command decides itself on the committed state ([`Decide`]), one event or a rejection, and the
/// aggregate's [`Command`](Self::Command), usually an enum with `#[derive(Command, Decide)]`, routes each to its
/// own decision.
///
/// # Examples
/// ```
/// use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::Events};
/// use serde::{Deserialize, Serialize};
/// use std::collections::BTreeSet;
///
/// #[derive(Default, Serialize, Deserialize)]
/// struct Concert {
///     booked: BTreeSet<String>,
/// }
///
/// #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// enum ConcertEvent {
///     SeatBooked { seat: String },
/// }
///
/// impl Events for ConcertEvent {
///     fn event_type(&self) -> &'static str {
///         "SeatBooked"
///     }
///
///     fn event_version(&self) -> i32 {
///         1
///     }
/// }
///
/// struct BookSeat {
///     seat: String,
/// }
///
/// #[derive(Debug, thiserror::Error)]
/// #[error("seat {0} is already booked")]
/// struct SeatTaken(String);
///
/// impl Aggregate for Concert {
///     const TYPE: &'static str = "concert";
///     type Id = String;
///     type Command = BookSeat;
///     type Event = ConcertEvent;
///     type Rejection = SeatTaken;
///     type Rules = ();
///
///     fn apply(&mut self, event: ConcertEvent) {
///         match event {
///             ConcertEvent::SeatBooked { seat } => {
///                 self.booked.insert(seat);
///             }
///         }
///     }
/// }
///
/// // The rule: a seat is booked once.
/// impl Decide<Concert> for BookSeat {
///     fn decide(self, concert: &Concert, _rules: &()) -> Result<ConcertEvent, SeatTaken> {
///         if concert.booked.contains(&self.seat) {
///             return Err(SeatTaken(self.seat));
///         }
///         Ok(ConcertEvent::SeatBooked { seat: self.seat })
///     }
/// }
///
/// let mut concert = Concert::default();
/// let booked = BookSeat { seat: "B4".into() }.decide(&concert, &()).unwrap();
/// concert.apply(booked);
/// assert!(BookSeat { seat: "B4".into() }.decide(&concert, &()).is_err());
/// ```
pub trait Aggregate: Default + Serialize + DeserializeOwned + Sync + Send {
    /// The name of the aggregate type, stored with its events and snapshots and part of every key of an instance:
    /// a published name never changes. Distinct from the id of an instance.
    const TYPE: &'static str;
    /// The version of the state's meaning, 1 unless the aggregate says otherwise. A snapshot is used only by the code of
    /// the same version: raise it when the type of the state or `apply` changes, or a step of a chain of event versions
    /// is corrected.
    const STATE_VERSION: i32 = 1;
    /// The id of an instance, e.g. a validated newtype. Its [`Display`](fmt::Display) is the instance's text: the
    /// key of its lock, of its events, snapshots and tasks in the store, and of the ids of its
    /// tasks ([`Causation::task_id`](crate::command::causation::Causation::task_id)); the command executor
    /// formats it once per command. The text is stored, so it never changes for an id; [`FromStr`] parses it back.
    type Id: fmt::Display + FromStr + Clone + Eq + Hash + Send + Sync + 'static;
    /// What the aggregate is asked to do, the one way its state changes: it decides itself
    /// ([`Decide`]), and it is `Send`, so that the future that executes it is. Usually an enum of the aggregate's
    /// command types, one per variant (`#[derive(Command, Decide)]`); the trait
    /// [`Command`](crate::domain::command::Command) describes one command type.
    type Command: Decide<Self> + Send;
    /// The changes of the state that commands decide and the store records: the enum of the
    /// aggregate's events ([`Events`]), one event type per variant; the trait
    /// [`Event`](crate::domain::event::Event) is the stored name and version of one such type.
    type Event: Events;
    /// Why a rule of the aggregate refused a command; the caller gets it back as the command's result, so it says
    /// what the user can change.
    type Rejection: std::error::Error;
    /// What the rules of the commands depend on besides the state, e.g. a limit from the configuration; the
    /// history does not depend on it (a load from history calls only [`apply`](Self::apply)).
    type Rules: Send + Sync;

    /// Deterministically applies an event to aggregate state.
    ///
    /// The store calls it when it loads the history or constructs a snapshot, and the framework on a copy of the
    /// committed state when a task planner needs the state the event leaves.
    /// A snapshot represents an event prefix; remaining events rebuild current state.
    /// Validation belongs in the command's decision, so a load from history never rechecks business rules.
    fn apply(&mut self, event: Self::Event);
}

/// One aggregate instance, unique across aggregate types: the same ID under two types is two keys.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) struct AggregateKey {
    aggregate_type: &'static str,
    aggregate_id: String,
}

impl AggregateKey {
    pub(crate) fn new(aggregate_type: &'static str, aggregate_id: String) -> Self {
        Self {
            aggregate_type,
            aggregate_id,
        }
    }

    /// The key of `id` under [`A::TYPE`](Aggregate::TYPE): its text is the id's `Display`, formatted here.
    pub(crate) fn of<A: Aggregate>(id: &A::Id) -> Self {
        Self::new(A::TYPE, id.to_string())
    }

    pub(crate) fn aggregate_id(&self) -> &str {
        &self.aggregate_id
    }
}

/// A ledger of deltas, the aggregate the unit tests of the stores, the projections and the test tools write and read;
/// its one command settles the ledger: the delta that brings the balance to zero, refused for a negative balance.
#[cfg(test)]
pub(crate) mod tests {
    use crate::domain::{aggregate::Aggregate, command::Decide, event::Events};
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Default, Clone, PartialEq, Serialize, Deserialize)]
    pub(crate) struct Ledger {
        pub balance: i64,
        pub history: Vec<i32>,
    }
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub(crate) struct Delta(pub i32);
    impl Events for Delta {
        fn event_type(&self) -> &'static str {
            "delta"
        }
        fn event_version(&self) -> i32 {
            1
        }
    }
    #[derive(Debug, PartialEq, thiserror::Error)]
    #[error("insufficient balance")]
    pub(crate) struct Rejected;
    impl Aggregate for Ledger {
        const TYPE: &'static str = "ledger";
        type Id = String;
        type Command = ();
        type Event = Delta;
        type Rejection = Rejected;
        type Rules = ();
        fn apply(&mut self, event: Delta) {
            self.balance += i64::from(event.0);
            self.history.push(event.0);
        }
    }
    impl Decide<Ledger> for () {
        fn decide(self, ledger: &Ledger, _: &()) -> Result<Delta, Rejected> {
            match i32::try_from(ledger.balance) {
                Ok(balance) if balance >= 0 => Ok(Delta(-balance)),
                _ => Err(Rejected),
            }
        }
    }
}

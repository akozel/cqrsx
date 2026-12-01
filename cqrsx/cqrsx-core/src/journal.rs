//! The aggregate store contract, persistence errors and repository-backed implementations.
pub mod feed;
pub mod repository;
pub mod serialized_event;
pub mod snapshot;
pub mod store;
pub mod upcaster;
pub mod wakeup;

use crate::{
    domain::{aggregate::Aggregate, command::CommandId, event::EventEnvelope},
    task::NewTask,
};
use chrono::{DateTime, Utc};
use std::{collections::HashMap, future::Future};

/// What a command gives every event it commits besides the event itself.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EventStamp {
    pub command_id: CommandId,
    /// The id of the first command of the chain; equal to `command_id` for a command that starts one.
    pub correlation_id: CommandId,
    /// When the attempt that committed wrote it, in whole microseconds (what PostgreSQL keeps).
    pub recorded_at: DateTime<Utc>,
    /// The application's metadata: the framework neither reads it nor names its keys.
    pub metadata: HashMap<String, String>,
}

/// The aggregate store: the port through which a command executor loads an aggregate from the journal and commits
/// its new events.
pub trait AggregateStore<A>: Send + Sync
where
    A: Aggregate,
{
    /// What a load hands the command executor (`StoreCommandExecutor`): the committed state and what the store needs
    /// back to commit on top of it.
    type Context: AggregateContext<A>;

    /// Every committed event of `aggregate_id`, in order, upcast and decoded.
    fn load_events(&self, aggregate_id: &str) -> impl Future<Output = Result<Vec<EventEnvelope<A>>, PersistenceError>> + Send;
    /// The committed state of `aggregate_id`: the snapshot, if any, and the events after it.
    fn load_aggregate(&self, aggregate_id: &str) -> impl Future<Output = Result<Self::Context, PersistenceError>> + Send;
    /// The sequence of the event the command `command_id` committed on the aggregate, if it committed one.
    ///
    /// An attempt asks it only when it wrote nothing: after a rejection of the rules, a refusal of the task planner
    /// or a refused write.
    fn sequence_of_command(
        &self,
        aggregate_id: &str,
        command_id: CommandId,
    ) -> impl Future<Output = Result<Option<usize>, PersistenceError>> + Send;
    /// Writes `events` and the tasks planned from them after the state `context` was loaded at, or fails if another
    /// commit came first. The tasks commit atomically with the events or the commit fails before writing anything; a task
    /// never commits without an event. A store without an outbox refuses non-empty `tasks`. Every event of the commit gets
    /// `stamp`.
    fn commit(
        &self,
        events: Vec<A::Event>,
        context: Self::Context,
        stamp: EventStamp,
        tasks: &[NewTask],
    ) -> impl Future<Output = Result<Vec<EventEnvelope<A>>, PersistenceError>> + Send;
}

/// The committed state of one aggregate as its store loaded it, with what the store needs to commit on top of it
/// (its last sequence, for the optimistic check). A command decides on a borrow of the state, so a decision never
/// changes the context.
pub trait AggregateContext<A>
where
    A: Aggregate,
{
    /// The committed state.
    fn aggregate(&self) -> &A;
    /// The sequence of the event `command_id` committed, among the events this context was loaded from.
    ///
    /// A context that knows no events answers `None`; a repeat is then recognised only after an attempt that wrote
    /// nothing.
    fn sequence_of_command(&self, command_id: CommandId) -> Option<usize>;
}

/// Validate a complete batch before applying or serializing any of its events.
pub(crate) fn checked_counter_add(current: usize, count: usize) -> Result<usize, crate::journal::PersistenceError> {
    current
        .checked_add(count)
        .ok_or_else(|| crate::journal::PersistenceError::Unexpected("event sequence or snapshot revision overflow".into()))
}

/// Errors of an aggregate store and of the event repository under it.
///
/// A store that can tell the category and the code of a failure wraps the error of its driver in
/// [`StorageFailure`](crate::diagnostics::StorageFailure) before it boxes it here; the logs of a failed command or
/// projection batch then carry them.
#[derive(Debug, thiserror::Error)]
pub enum PersistenceError {
    /// Another write came first: a commit after the loaded sequence, a view written after it was read.
    #[error("conflict with a concurrent write")]
    Conflict,
    /// The store could not be reached.
    #[error("{0}")]
    Connection(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),
    /// Stored data does not decode into the current types (an event, a snapshot, a view).
    #[error("{0}")]
    Deserialization(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),
    /// Any other failure of the store, or a violated invariant.
    #[error("{0}")]
    Unexpected(#[source] Box<dyn std::error::Error + Send + Sync + 'static>),
    /// A view document is behind the delivered events: it has applied `expected - 1` of its
    /// aggregate and the batch continues at `found`. Nothing of the batch is written; the document
    /// stays a correct prefix of its aggregate's history until a rebuild of the key fills the gap.
    #[error("sequence gap: expected event {expected}, found {found}")]
    SequenceGap {
        /// The next event the document can apply (`last_sequence + 1`).
        expected: usize,
        /// The first event of the batch above `expected`.
        found: usize,
    },
}

/// Wrong JSON (its syntax, or data that does not fit the type) does not decode; a read that failed or stopped short is
/// a technical failure.
impl From<serde_json::Error> for PersistenceError {
    fn from(err: serde_json::Error) -> Self {
        if err.is_syntax() || err.is_data() {
            Self::Deserialization(Box::new(err))
        } else {
            Self::Unexpected(Box::new(err))
        }
    }
}

/// Decodes JSON text the journal stored (an event's payload or metadata, a snapshot): the text is whole, so a value that
/// ends before its end is damaged data, like wrong syntax, and never a read that stopped short.
pub(crate) fn decode_stored<T: serde::de::DeserializeOwned>(text: &str) -> Result<T, PersistenceError> {
    serde_json::from_str(text).map_err(|err| PersistenceError::Deserialization(Box::new(err)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io;

    #[test]
    fn stored_text_that_ends_early_or_does_not_fit_does_not_decode() {
        for text in ["", "{", "[1,", "false", "?"] {
            assert!(
                matches!(decode_stored::<u32>(text), Err(PersistenceError::Deserialization(e)) if e.is::<serde_json::Error>()),
                "{text:?}"
            );
        }
        assert_eq!(decode_stored::<u32>("7").unwrap(), 7);
    }
    fn serde_errors() -> Vec<serde_json::Error> {
        struct BrokenReader;
        impl io::Read for BrokenReader {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::Error::other("reader failed"))
            }
        }
        vec![
            serde_json::from_str::<u32>("false").unwrap_err(),
            serde_json::from_str::<u32>("?").unwrap_err(),
            serde_json::from_str::<u32>("").unwrap_err(),
            serde_json::from_reader::<_, u32>(BrokenReader).unwrap_err(),
        ]
    }
    #[test]
    fn serde_data_syntax_eof_and_io_keep_distinct_mappings_and_causes() {
        for error in serde_errors() {
            let deserialization = matches!(
                error.classify(),
                serde_json::error::Category::Data | serde_json::error::Category::Syntax
            );
            let original = error.to_string();
            let mapped = PersistenceError::from(error);
            assert_eq!(mapped.to_string(), original);
            match mapped {
                PersistenceError::Deserialization(e) if deserialization => assert!(e.is::<serde_json::Error>()),
                PersistenceError::Unexpected(e) if !deserialization => assert!(e.is::<serde_json::Error>()),
                _ => panic!("incorrect serde category"),
            }
        }
    }
}

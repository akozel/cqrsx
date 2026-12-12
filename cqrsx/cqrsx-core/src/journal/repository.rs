use crate::{
    domain::{aggregate::Aggregate, command::CommandId, event::EventFormat},
    journal::{
        PersistenceError,
        feed::{FeedEntry, Position},
        serialized_event::SerializedEvent,
        snapshot::SerializedSnapshot,
    },
    task::NewTask,
};
use std::future::Future;

/// A stored format of a journal: the type and the version some event of an aggregate type is stored under. It owns
/// its name, which comes from the store. The order is the order of the type's name by bytes, then of the version.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StoredFormat {
    pub event_type: String,
    pub event_version: i32,
}

impl StoredFormat {
    /// The format as the code names one: what `Events::FORMATS` lists.
    pub fn format(&self) -> EventFormat<'_> {
        EventFormat {
            event_type: &self.event_type,
            event_version: self.event_version,
        }
    }
}

/// The persistence behind an `EventSourcedStore`: the events and snapshots of every aggregate,
/// written one commit per transaction, and the journal of an aggregate type read in commit order
/// (`feed_after`, `head`, `aggregate_ids_after`; see `journal::feed`), and the formats its events are stored under
/// (`stored_formats`).
pub trait EventRepository: Send + Sync {
    /// Every event of `aggregate_id`, in the order of its sequence.
    fn events<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> impl Future<Output = Result<Vec<SerializedEvent>, PersistenceError>> + Send;

    /// The events of `aggregate_id` whose sequence is above `after_sequence`, in order: what follows a snapshot.
    fn events_after<A: Aggregate>(
        &self,
        aggregate_id: &str,
        after_sequence: usize,
    ) -> impl Future<Output = Result<Vec<SerializedEvent>, PersistenceError>> + Send;

    /// The stored snapshot of `aggregate_id`, or `None` if it has none.
    fn snapshot<A: Aggregate>(
        &self,
        aggregate_id: &str,
    ) -> impl Future<Output = Result<Option<SerializedSnapshot>, PersistenceError>> + Send;

    /// The sequence of the event the command `command_id` committed on the aggregate `aggregate_id` of type `A`, if it
    /// committed one. A command commits at most one event of an aggregate (the journal's unique key), wherever the
    /// aggregate's snapshot stands.
    fn sequence_of_command<A: Aggregate>(
        &self,
        aggregate_id: &str,
        command_id: CommandId,
    ) -> impl Future<Output = Result<Option<usize>, PersistenceError>> + Send;

    /// Writes `events` and, when given, `snapshot_update` in one transaction; a taken sequence or command id, or a
    /// snapshot that moved since the load, fails the whole commit with [`PersistenceError::Conflict`].
    fn persist<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<crate::journal::snapshot::SerializedSnapshot>,
    ) -> impl Future<Output = Result<(), PersistenceError>> + Send;

    /// Commits the events, the snapshot and the tasks planned from them in one transaction. A repository
    /// with an outbox overrides it; this default has none: it refuses non-empty `tasks` before any I/O and
    /// otherwise is [`persist`](Self::persist).
    fn persist_with_tasks<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<SerializedSnapshot>,
        tasks: &[NewTask],
    ) -> impl Future<Output = Result<(), PersistenceError>> + Send {
        async move {
            if !tasks.is_empty() {
                return Err(PersistenceError::Unexpected(
                    "the event repository has no outbox: its commits cannot publish tasks".into(),
                ));
            }
            self.persist::<A>(events, snapshot_update).await
        }
    }

    /// The events of aggregate type `A` after `after` in the order of [`Position`], taken from the
    /// transactions that had finished when the read began: at least `limit` events when that many
    /// exist, and always to the end of the last transaction started, so a page never cuts a commit in
    /// two. Positions never decrease along a page; inside one aggregate the sequence grows by one.
    /// A reader that keeps the last position of every page sees every event exactly once: a slower
    /// transaction with a lower id is waited for, never skipped. `limit == 0` is an error.
    fn feed_after<A: Aggregate>(
        &self,
        after: Position,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<FeedEntry>, PersistenceError>> + Send;

    /// The greatest position among the written events of aggregate type `A`, [`Position::START`]
    /// for an empty journal. It can lie above what `feed_after` returns yet, while a slower
    /// transaction with a lower id is still open.
    fn head<A: Aggregate>(&self) -> impl Future<Output = Result<Position, PersistenceError>> + Send;

    /// The ids of the aggregates of type `A` above `after` in id order, at most `limit` of them:
    /// the keys of a journal page by page, for a projection that rebuilds its documents.
    /// `limit == 0` is an error.
    fn aggregate_ids_after<A: Aggregate>(
        &self,
        after: &str,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<String>, PersistenceError>> + Send;

    /// The stored formats of aggregate type `A`: the type and the version of its events, each format once however many
    /// events have it, in the order of [`StoredFormat`]; empty for a type without events. It answers from what is
    /// committed when the read begins. A store of production answers without reading the events, at a cost that follows
    /// the number of formats, not of events; the journal in memory walks its rows.
    fn stored_formats<A: Aggregate>(&self) -> impl Future<Output = Result<Vec<StoredFormat>, PersistenceError>> + Send;
}

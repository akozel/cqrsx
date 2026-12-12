//! A repository double over a real one: its writes reach the database and their acknowledgement is lost.
use super::*;

/// A repository whose writes go through and then answer a connection error, as a lost acknowledgement does: the outcome of
/// the write is unknown to the node, though the write is in the database.
#[derive(Clone)]
pub(crate) struct LostAcknowledgements<R> {
    pub(crate) inner: R,
}

impl<R: EventRepository> EventRepository for LostAcknowledgements<R> {
    async fn events<A: Aggregate>(&self, aggregate_id: &str) -> Result<Vec<SerializedEvent>, PersistenceError> {
        self.inner.events::<A>(aggregate_id).await
    }

    async fn events_after<A: Aggregate>(
        &self,
        aggregate_id: &str,
        after_sequence: usize,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        self.inner.events_after::<A>(aggregate_id, after_sequence).await
    }

    async fn snapshot<A: Aggregate>(&self, aggregate_id: &str) -> Result<Option<SerializedSnapshot>, PersistenceError> {
        self.inner.snapshot::<A>(aggregate_id).await
    }

    async fn sequence_of_command<A: Aggregate>(
        &self,
        aggregate_id: &str,
        command_id: CommandId,
    ) -> Result<Option<usize>, PersistenceError> {
        self.inner.sequence_of_command::<A>(aggregate_id, command_id).await
    }

    async fn persist<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<SerializedSnapshot>,
    ) -> Result<(), PersistenceError> {
        self.persist_with_tasks::<A>(events, snapshot_update, &[]).await
    }

    async fn persist_with_tasks<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<SerializedSnapshot>,
        tasks: &[NewTask],
    ) -> Result<(), PersistenceError> {
        self.inner.persist_with_tasks::<A>(events, snapshot_update, tasks).await?;
        Err(PersistenceError::Connection(
            "the acknowledgement of the write was lost".into(),
        ))
    }

    async fn feed_after<A: Aggregate>(
        &self,
        after: cqrsx_core::journal::feed::Position,
        limit: usize,
    ) -> Result<Vec<cqrsx_core::journal::feed::FeedEntry>, PersistenceError> {
        self.inner.feed_after::<A>(after, limit).await
    }

    async fn head<A: Aggregate>(&self) -> Result<cqrsx_core::journal::feed::Position, PersistenceError> {
        self.inner.head::<A>().await
    }

    async fn aggregate_ids_after<A: Aggregate>(&self, after: &str, limit: usize) -> Result<Vec<String>, PersistenceError> {
        self.inner.aggregate_ids_after::<A>(after, limit).await
    }

    async fn stored_formats<A: Aggregate>(&self) -> Result<Vec<StoredFormat>, PersistenceError> {
        self.inner.stored_formats::<A>().await
    }
}

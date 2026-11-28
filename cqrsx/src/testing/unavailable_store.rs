//! An aggregate store that is never reachable.
use crate::{
    domain::{aggregate::Aggregate, command::CommandId, event::EventEnvelope},
    journal::{AggregateStore, EventStamp, PersistenceError, store::CommittedAggregate},
    task::NewTask,
};

/// Every call fails with [`PersistenceError::Connection`], which the command boundary
/// reports as [`Unavailable`](crate::command::CommandError::Unavailable). Drives the
/// "storage unavailable" branches of a use case and proves that a path never touches storage.
#[derive(Clone, Copy, Debug, Default)]
pub struct UnavailableStore;

fn unavailable() -> PersistenceError {
    PersistenceError::Connection("the event store is unavailable".into())
}

impl<A: Aggregate> AggregateStore<A> for UnavailableStore {
    type Context = CommittedAggregate<A>;

    async fn load_events(&self, _: &str) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        Err(unavailable())
    }

    async fn load_aggregate(&self, _: &str) -> Result<Self::Context, PersistenceError> {
        Err(unavailable())
    }

    async fn sequence_of_command(&self, _: &str, _: CommandId) -> Result<Option<usize>, PersistenceError> {
        Err(unavailable())
    }

    async fn commit(
        &self,
        _: Vec<A::Event>,
        _: Self::Context,
        _: EventStamp,
        _: &[NewTask],
    ) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        Err(unavailable())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{aggregate::tests::Ledger as TestAggregate, command::CommandId};
    use chrono::Utc;
    use std::collections::HashMap;

    #[tokio::test]
    async fn every_call_fails_as_a_connection_error() {
        let store = UnavailableStore;
        assert!(matches!(
            AggregateStore::<TestAggregate>::load_events(&store, "id").await,
            Err(PersistenceError::Connection(error)) if error.to_string() == "the event store is unavailable"
        ));
        assert!(matches!(
            AggregateStore::<TestAggregate>::load_aggregate(&store, "id").await,
            Err(PersistenceError::Connection(_))
        ));
        assert!(matches!(
            AggregateStore::<TestAggregate>::sequence_of_command(&store, "id", CommandId::generate()).await,
            Err(PersistenceError::Connection(_))
        ));
        let context = CommittedAggregate {
            aggregate_id: "id".into(),
            aggregate: TestAggregate::default(),
            last_sequence: 0,
            snapshot_revision: None,
        };
        let command_id = CommandId::generate();
        let stamp = EventStamp {
            command_id,
            correlation_id: command_id,
            recorded_at: Utc::now(),
            metadata: HashMap::new(),
        };
        assert!(matches!(
            store.commit(vec![], context, stamp, &[]).await,
            Err(PersistenceError::Connection(_))
        ));
    }
}

use crate::support::ledger::*;
use cqrsx::command::CommandExecutor;
use cqrsx::domain::command::CommandId;
use cqrsx::{journal::store::EventSourcedStore, memory::event_repository::MemoryEventRepository};
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use {
    cqrsx::command::CommandError, cqrsx::command::executor::StoreCommandExecutor,
    cqrsx::command::retry::AggregateConflictRetryPolicy, cqrsx::domain::event::EventEnvelope, cqrsx::journal::AggregateStore,
    cqrsx::journal::EventStamp,
};
#[derive(Clone)]
struct LostAcknowledgementStore {
    inner: Arc<EventSourcedStore<MemoryEventRepository, Ledger>>,
    commits: Arc<AtomicUsize>,
}

impl AggregateStore<Ledger> for LostAcknowledgementStore {
    type Context = <EventSourcedStore<MemoryEventRepository, Ledger> as AggregateStore<Ledger>>::Context;
    async fn load_events(&self, id: &str) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx::journal::PersistenceError> {
        self.inner.load_events(id).await
    }
    async fn load_aggregate(&self, id: &str) -> Result<Self::Context, cqrsx::journal::PersistenceError> {
        self.inner.load_aggregate(id).await
    }
    async fn sequence_of_command(
        &self,
        id: &str,
        command_id: CommandId,
    ) -> Result<Option<usize>, cqrsx::journal::PersistenceError> {
        self.inner.sequence_of_command(id, command_id).await
    }

    async fn commit(
        &self,
        events: Vec<Delta>,
        context: Self::Context,
        stamp: EventStamp,
        tasks: &[cqrsx::task::NewTask],
    ) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx::journal::PersistenceError> {
        self.inner.commit(events, context, stamp, tasks).await?;
        self.commits.fetch_add(1, Ordering::SeqCst);
        Err(cqrsx::journal::PersistenceError::Connection(Box::new(io::Error::other(
            "acknowledgement lost after commit",
        ))))
    }
}

#[tokio::test]
async fn unknown_commit_outcome_never_fast_retries_an_already_committed_command() {
    let store = LostAcknowledgementStore {
        inner: Arc::new(EventSourcedStore::new(MemoryEventRepository::default())),
        commits: Arc::default(),
    };
    let observed = store.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let commands = seen.clone();
    let executor = StoreCommandExecutor::new(
        store,
        Services(commands),
        AggregateConflictRetryPolicy::try_new(3, Duration::ZERO, Duration::ZERO, 0.0).unwrap(),
        cqrsx::command::locks::LockLimits::default(),
    );
    assert_eq!(
        CommandExecutor::execute(&executor, &"lost-ack".into(), CommandId::generate(), Command::Adjust(1)).await,
        Err(CommandError::Unavailable)
    );
    assert_eq!(observed.commits.load(Ordering::SeqCst), 1);
    assert_eq!(*seen.lock().unwrap(), vec!["decide"]);
    assert_eq!(observed.inner.load_events("lost-ack").await.unwrap().len(), 1);
}

/// Scenario E2: the commit went through and its acknowledgement was lost; the caller repeats the same command id.
#[tokio::test]
async fn repeating_the_id_of_a_command_whose_acknowledgement_was_lost_is_a_duplicate() {
    let store = LostAcknowledgementStore {
        inner: Arc::new(EventSourcedStore::new(MemoryEventRepository::default())),
        commits: Arc::default(),
    };
    let observed = store.clone();
    let seen = Arc::new(Mutex::new(Vec::new()));
    let executor = StoreCommandExecutor::new(
        store,
        Services(seen.clone()),
        AggregateConflictRetryPolicy::try_new(3, Duration::ZERO, Duration::ZERO, 0.0).unwrap(),
        cqrsx::command::locks::LockLimits::default(),
    );
    let command_id = CommandId::generate();
    assert_eq!(
        CommandExecutor::execute(&executor, &"lost-ack".into(), command_id, Command::Adjust(1)).await,
        Err(CommandError::Unavailable)
    );
    assert_eq!(
        CommandExecutor::execute(&executor, &"lost-ack".into(), command_id, Command::Adjust(1)).await,
        Err(CommandError::Duplicate { sequence: 1 })
    );
    assert_eq!(observed.commits.load(Ordering::SeqCst), 1);
    assert_eq!(*seen.lock().unwrap(), vec!["decide"]);
    assert_eq!(observed.inner.load_events("lost-ack").await.unwrap().len(), 1);
}

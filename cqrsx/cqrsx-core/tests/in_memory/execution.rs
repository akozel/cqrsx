use std::collections::HashMap;

use cqrsx_core::command::CommandError;
use cqrsx_core::command::executor::StoreCommandExecutor;
use cqrsx_core::command::locks::LockLimits;
use cqrsx_core::command::metadata::CommandMetadata;
use cqrsx_core::command::retry::AggregateConflictRetryPolicy;
use cqrsx_core::domain::command::CommandId;
use cqrsx_core::journal::AggregateStore;
use cqrsx_core::journal::EventStamp;
use cqrsx_core::journal::store::EventSourcedStore;
use cqrsx_core::memory::event_repository::MemoryEventRepository;

use crate::support::ledger::*;

/// The sequence and the delta of every event of the wallet in `store`.
async fn journal(store: &EventSourcedStore<MemoryEventRepository, Ledger>) -> Vec<(usize, LedgerEvent)> {
    let events = store.load_events("wallet").await.unwrap();
    events.into_iter().map(|event| (event.sequence, event.payload)).collect()
}

/// Each accepted command adds one event after the last, with the ids and the metadata it was given; a refused one
/// leaves the journal as it was.
#[tokio::test]
async fn accepted_commands_append_one_event_each_and_a_refused_one_appends_nothing() {
    let store = EventSourcedStore::<_, Ledger>::new(MemoryEventRepository::default());
    let executor = StoreCommandExecutor::new(
        store.clone(),
        Services::default(),
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    );
    let entries = HashMap::from([("channel".to_owned(), "kiosk".to_owned())]);
    let command_id = CommandId::generate();
    let opened = executor
        .execute_with_metadata(
            &"wallet".into(),
            command_id,
            Command::Adjust(10),
            CommandMetadata::default().with_entries(entries.clone()),
        )
        .await
        .unwrap();
    let [event] = opened.events.as_slice() else {
        panic!("one command, one event: {:?}", opened.events);
    };
    assert_eq!(
        (event.sequence, event.command_id, event.correlation_id),
        (1, command_id, command_id)
    );
    assert_eq!(event.metadata, entries);
    assert_eq!(journal(&store).await, [(1, LedgerEvent::Delta(Delta(10)))]);

    let spent = executor
        .execute(&"wallet".into(), CommandId::generate(), Command::Adjust(-4))
        .await
        .unwrap();
    assert_eq!(spent.events.iter().map(|event| event.sequence).collect::<Vec<_>>(), [2]);
    assert_eq!(
        journal(&store).await,
        [(1, LedgerEvent::Delta(Delta(10))), (2, LedgerEvent::Delta(Delta(-4)))]
    );

    let overdrawn = executor
        .execute(&"wallet".into(), CommandId::generate(), Command::Adjust(-7))
        .await;
    assert_eq!(overdrawn, Err(CommandError::Rejected(Rejected)));
    assert_eq!(
        journal(&store).await,
        [(1, LedgerEvent::Delta(Delta(10))), (2, LedgerEvent::Delta(Delta(-4)))],
        "a refusal writes nothing"
    );
}

mod contracts {
    use super::*;
    use cqrsx_core::{
        command::{CommandError, executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy},
        domain::event::EventEnvelope,
        journal::wakeup::CommitWakeup,
        task::NewTask,
    };
    use std::{
        future::Future,
        pin::pin,
        sync::{Arc, Mutex},
        task::{Context, Waker},
        time::Duration,
    };
    use {
        cqrsx_core::journal::AggregateContext,
        cqrsx_core::journal::AggregateStore,
        cqrsx_core::journal::store::{CommittedAggregate, EventSourcedStore},
        cqrsx_core::memory::event_repository::MemoryEventRepository,
    };

    type Calls = Arc<Mutex<Vec<&'static str>>>;

    #[derive(Clone)]
    struct Store {
        inner: EventSourcedStore<MemoryEventRepository, Ledger>,
        calls: Calls,
        failure: Option<&'static str>,
    }
    impl AggregateStore<Ledger> for Store {
        type Context = CommittedAggregate<Ledger>;
        async fn load_events(&self, id: &str) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx_core::journal::PersistenceError> {
            self.inner.load_events(id).await
        }
        async fn load_aggregate(&self, id: &str) -> Result<Self::Context, cqrsx_core::journal::PersistenceError> {
            self.calls.lock().unwrap().push("load");
            if self.failure == Some("load") {
                return Err(cqrsx_core::journal::PersistenceError::Connection("load failed".into()));
            }
            self.inner.load_aggregate(id).await
        }
        async fn sequence_of_command(
            &self,
            id: &str,
            command_id: CommandId,
        ) -> Result<Option<usize>, cqrsx_core::journal::PersistenceError> {
            self.calls.lock().unwrap().push("lookup");
            if self.failure == Some("lookup") {
                return Err(cqrsx_core::journal::PersistenceError::Connection("lookup failed".into()));
            }
            self.inner.sequence_of_command(id, command_id).await
        }

        async fn commit(
            &self,
            events: Vec<LedgerEvent>,
            context: Self::Context,
            stamp: EventStamp,
            tasks: &[NewTask],
        ) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx_core::journal::PersistenceError> {
            self.calls.lock().unwrap().push("commit");
            // Commit receives the unchanged committed state.
            assert!(context.aggregate().history.is_empty());
            if self.failure == Some("commit") {
                return Err(cqrsx_core::journal::PersistenceError::Conflict);
            }
            self.inner.commit(events, context, stamp, tasks).await
        }
    }
    /// An executor over `store` with one attempt per command that wakes `wakeup` after a commit with an event.
    fn executor<S>(store: S, calls: &Calls, wakeup: &CommitWakeup) -> StoreCommandExecutor<Ledger, S>
    where
        S: AggregateStore<Ledger> + Send + Sync,
    {
        let services = Services(calls.clone());
        let one_attempt = AggregateConflictRetryPolicy::try_new(1, Duration::ZERO, Duration::ZERO, 0.0).unwrap();
        StoreCommandExecutor::new(store, services, one_attempt, LockLimits::default()).with_commit_wakeup(wakeup.clone())
    }

    #[tokio::test]
    async fn load_decide_commit_preserves_the_rules_and_metadata_and_returns_the_event() {
        let calls = Calls::default();
        let store = Store {
            inner: EventSourcedStore::new(MemoryEventRepository::default()),
            calls: Arc::clone(&calls),
            failure: None,
        };
        let framework = StoreCommandExecutor::new(
            store,
            Services(Arc::clone(&calls)),
            AggregateConflictRetryPolicy::default(),
            LockLimits::default(),
        );
        let entries = HashMap::from([("trace".to_owned(), "данные 🦀".to_owned())]);
        let command_id = CommandId::generate();
        let events = framework
            .execute_with_metadata(
                &"account".into(),
                command_id,
                Command::Adjust(5),
                CommandMetadata::default().with_entries(entries.clone()),
            )
            .await
            .unwrap()
            .events;
        assert_eq!(*calls.lock().unwrap(), ["load", "decide", "commit"]);
        assert_eq!(events.len(), 1);
        for (i, event) in events.iter().enumerate() {
            assert_eq!(event.aggregate_id, "account");
            assert_eq!(event.sequence, i + 1);
            assert_eq!(event.payload, LedgerEvent::Delta(Delta([5][i])));
            assert_eq!((event.command_id, event.correlation_id), (command_id, command_id));
            assert_eq!(event.metadata, entries);
        }
    }
    #[tokio::test]
    async fn every_failure_boundary_wakes_nobody() {
        for (failure, command, expected) in [
            (Some("load"), Command::Adjust(5), vec!["load"]),
            // A rejection, a lookup after it and a refused write with a lookup after it: the lookup is made only by an
            // attempt that wrote nothing.
            (None, Command::Adjust(-6), vec!["load", "decide", "lookup"]),
            (Some("lookup"), Command::Adjust(-6), vec!["load", "decide", "lookup"]),
            (Some("commit"), Command::Adjust(5), vec!["load", "decide", "commit", "lookup"]),
        ] {
            let calls = Calls::default();
            let wakeup = CommitWakeup::new();
            let inner = EventSourcedStore::new(MemoryEventRepository::default());
            let store = Store {
                inner: inner.clone(),
                calls: calls.clone(),
                failure,
            };
            let executor = executor(store, &calls, &wakeup);
            // A processor waiting for the next commit, as it would be at its poll.
            let mut woken = pin!(wakeup.wait());
            assert!(woken.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
            let result = executor.execute(&"account".into(), CommandId::generate(), command).await;
            match failure {
                Some("load" | "lookup") => assert_eq!(result, Err(CommandError::Unavailable)),
                Some("commit") => assert_eq!(result, Err(CommandError::Conflict)),
                _ => assert_eq!(result, Err(CommandError::Rejected(Rejected))),
            }
            assert_eq!(*calls.lock().unwrap(), expected);
            assert!(woken.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
            assert!(inner.load_events("account").await.unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn a_duplicate_wakes_nobody_and_stops_after_the_load() {
        let calls = Calls::default();
        let wakeup = CommitWakeup::new();
        let inner = EventSourcedStore::new(MemoryEventRepository::default());
        let store = Store {
            inner: inner.clone(),
            calls: calls.clone(),
            failure: None,
        };
        let executor = executor(store, &calls, &wakeup);
        let command_id = CommandId::generate();
        let first = executor.execute(&"account".into(), command_id, Command::Adjust(5)).await;
        assert_eq!(first.unwrap().events.len(), 1);
        // A processor waiting for the next commit, as it would be at its poll.
        let mut woken = pin!(wakeup.wait());
        assert!(woken.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
        calls.lock().unwrap().clear();
        let again = executor.execute(&"account".into(), command_id, Command::Adjust(5)).await;
        assert_eq!(again, Err(CommandError::Duplicate { sequence: 1 }));
        assert_eq!(*calls.lock().unwrap(), ["load"]);
        assert!(woken.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_pending());
        assert_eq!(inner.load_events("account").await.unwrap().len(), 1);
    }
}

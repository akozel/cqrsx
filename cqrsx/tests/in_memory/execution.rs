// Derived from cqrs-es 0.5.0 (Apache-2.0), copyright upstream contributors.
// Modified for cqrsx; see doc/components.md#upstream-attribution and cqrsx/licenses/.
use std::collections::HashMap;

use cqrsx::command::CommandError;
use cqrsx::command::executor::StoreCommandExecutor;
use cqrsx::command::locks::LockLimits;
use cqrsx::command::metadata::CommandMetadata;
use cqrsx::command::retry::AggregateConflictRetryPolicy;
use cqrsx::domain::command::CommandId;
use cqrsx::journal::AggregateStore;
use cqrsx::journal::EventStamp;
use cqrsx::journal::store::EventSourcedStore;
use cqrsx::memory::event_repository::MemoryEventRepository;

use crate::support::scenario::*;

#[tokio::test]
async fn framework_test() {
    let aggregate_store = EventSourcedStore::<_, TestAggregate>::new(MemoryEventRepository::default());

    let cqrsx = StoreCommandExecutor::new(
        aggregate_store.clone(),
        TestService,
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    );
    let uuid = uuid::Uuid::new_v4().to_string();
    let id = uuid.clone();
    let metadata = CommandMetadata::default().with_entries(entries());
    let command_id = CommandId::generate();
    let committed = cqrsx
        .execute_with_metadata(
            &id,
            command_id,
            TestCommand::ConfirmTest(ConfirmTest { test_name: uuid.clone() }),
            metadata,
        )
        .await
        .unwrap();
    assert_eq!(
        (committed.events[0].command_id, committed.events[0].correlation_id),
        (command_id, command_id)
    );
    assert_eq!(committed.events[0].metadata, entries());

    assert_eq!(1, aggregate_store.load_events(&id).await.unwrap().len());
    assert_eq!(committed.events.iter().map(|e| e.sequence).collect::<Vec<_>>(), [1]);

    let test = "TEST_A";
    let id = uuid.clone();
    let committed = cqrsx
        .execute(
            &id,
            CommandId::generate(),
            TestCommand::ConfirmTest(ConfirmTest {
                test_name: test.to_string(),
            }),
        )
        .await
        .unwrap();

    assert_eq!(committed.events.iter().map(|e| e.sequence).collect::<Vec<_>>(), [2]);
    let stored_event_count = aggregate_store.load_events(uuid.clone().as_str()).await.unwrap().len();
    assert_eq!(2, stored_event_count);

    let id = uuid.clone();
    let err = cqrsx
        .execute(
            &id,
            CommandId::generate(),
            TestCommand::ConfirmTest(ConfirmTest {
                test_name: test.to_string(),
            }),
        )
        .await
        .unwrap_err();
    match err {
        CommandError::Rejected(payload) => {
            assert_eq!("test already performed", payload.0.as_str());
        }
        _ => panic!("not the expected error"),
    }

    let stored_event_count = aggregate_store.load_events(uuid.clone().as_str()).await.unwrap().len();
    assert_eq!(2, stored_event_count);
}

mod contracts {
    use super::*;
    use cqrsx::{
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
        crate::support::ledger::*,
        cqrsx::journal::AggregateContext,
        cqrsx::journal::AggregateStore,
        cqrsx::journal::store::{CommittedAggregate, EventSourcedStore},
        cqrsx::memory::event_repository::MemoryEventRepository,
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
        async fn load_events(&self, id: &str) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx::journal::PersistenceError> {
            self.inner.load_events(id).await
        }
        async fn load_aggregate(&self, id: &str) -> Result<Self::Context, cqrsx::journal::PersistenceError> {
            self.calls.lock().unwrap().push("load");
            if self.failure == Some("load") {
                return Err(cqrsx::journal::PersistenceError::Connection("load failed".into()));
            }
            self.inner.load_aggregate(id).await
        }
        async fn sequence_of_command(
            &self,
            id: &str,
            command_id: CommandId,
        ) -> Result<Option<usize>, cqrsx::journal::PersistenceError> {
            self.calls.lock().unwrap().push("lookup");
            if self.failure == Some("lookup") {
                return Err(cqrsx::journal::PersistenceError::Connection("lookup failed".into()));
            }
            self.inner.sequence_of_command(id, command_id).await
        }

        async fn commit(
            &self,
            events: Vec<Delta>,
            context: Self::Context,
            stamp: EventStamp,
            tasks: &[NewTask],
        ) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx::journal::PersistenceError> {
            self.calls.lock().unwrap().push("commit");
            // Commit receives the unchanged committed state.
            assert!(context.aggregate().history.is_empty());
            if self.failure == Some("commit") {
                return Err(cqrsx::journal::PersistenceError::Conflict);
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
            assert_eq!(event.payload, Delta([5][i]));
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

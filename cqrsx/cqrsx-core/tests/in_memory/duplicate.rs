//! A command id the journal of an aggregate already holds, end to end in memory: a repeated id is a duplicate that
//! writes nothing, whatever mix of commands, rejections and snapshots came before it. A repeat whose event the load read
//! (one after the last snapshot) is not even decided; an older one is decided, and the journal tells the attempt that
//! wrote nothing that the id is taken.
use crate::support::ledger::{Command, Delta, Ledger, LedgerEvent, Rejected, Services};
use cqrsx_core::{
    command::{
        CommandError,
        causation::Causation,
        executor::StoreCommandExecutor,
        locks::LockLimits,
        planner::{Decision, TaskPlanError, TaskPlanner},
        retry::AggregateConflictRetryPolicy,
    },
    domain::{aggregate::Aggregate, command::CommandId, event::EventEnvelope},
    journal::{
        AggregateContext, AggregateStore, EventStamp, PersistenceError, repository::EventRepository, store::EventSourcedStore,
    },
    memory::event_repository::MemoryEventRepository,
    task::{NewTask, Task, format::TaskFormat},
};
use proptest::prelude::*;
use serde::Serialize;
use std::{collections::HashMap, num::NonZeroUsize, time::Duration};

/// The one task of every decision: the balance it leaves.
#[derive(Serialize)]
struct Balance {
    after: i64,
}

impl Task for Balance {
    const TYPE: &'static str = "balance";
    const VERSION: i32 = 1;
}

struct BalancePlanner;

impl TaskPlanner<Ledger> for BalancePlanner {
    fn plan(&self, decision: &Decision<'_, Ledger>) -> Result<Vec<NewTask>, TaskPlanError> {
        Ok(vec![NewTask::try_new(Balance {
            after: decision.state.balance,
        })?])
    }
}

/// How many ledgers a case runs on.
const LEDGERS: usize = 2;
/// How many command ids the operations of a case draw from: few, so that ids repeat.
const COMMAND_IDS: usize = 4;

/// What the model expects of one aggregate: its balance and the event each applied command id wrote.
#[derive(Default)]
struct Model {
    balance: i64,
    applied: HashMap<usize, usize>,
    events: usize,
}

/// The answer the model expects of one operation.
#[derive(Debug, PartialEq)]
enum Expected {
    Duplicate { sequence: usize },
    Rejected,
    Accepted { sequence: usize },
}

impl Model {
    /// Applies the operation to the model and says what the executor must answer and whether it decides the command.
    /// A repeat is decided when its event is at or below the last snapshot, which the load did not read: the store
    /// takes a snapshot every `interval` events.
    fn expect(&mut self, command_id: usize, value: i32, interval: usize) -> (Expected, bool) {
        if let Some(&sequence) = self.applied.get(&command_id) {
            let last_snapshot = self.events / interval * interval;
            return (Expected::Duplicate { sequence }, sequence <= last_snapshot);
        }
        if self.balance + i64::from(value) < 0 {
            // A rejected id is not remembered: it may be decided again.
            return (Expected::Rejected, true);
        }
        self.balance += i64::from(value);
        self.events += 1;
        self.applied.insert(command_id, self.events);
        (Expected::Accepted { sequence: self.events }, true)
    }
}

fn no_delay() -> AggregateConflictRetryPolicy {
    AggregateConflictRetryPolicy::try_new(1, Duration::ZERO, Duration::ZERO, 0.0).unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]
    #[test]
    fn a_repeated_command_id_changes_nothing_whatever_came_before_it(
        operations in proptest::collection::vec((0..LEDGERS, 0..COMMAND_IDS, -4..6_i32), 1..40),
        interval in 1..5_usize,
    ) {
        let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        runtime.block_on(async {
            let journal = MemoryEventRepository::default();
            let store = EventSourcedStore::<_, Ledger>::new(journal.clone())
                .with_snapshots(NonZeroUsize::new(interval).unwrap());
            let services = Services::default();
            let executor = StoreCommandExecutor::new(store.clone(), services.clone(), no_delay(), LockLimits::default())
                .with_task_planner(BalancePlanner);
            let ids: Vec<CommandId> = (0..COMMAND_IDS).map(|_| CommandId::generate()).collect();
            let keys: Vec<String> = (0..LEDGERS).map(|ledger| format!("ledger-{ledger}")).collect();
            let mut models: Vec<Model> = (0..LEDGERS).map(|_| Model::default()).collect();
            let mut decisions = 0;

            for (ledger, command_id, value) in operations {
                let (expected, decided) = models[ledger].expect(command_id, value, interval);
                decisions += usize::from(decided);
                let answer = executor.execute(&keys[ledger], ids[command_id], Command::Adjust(value)).await;
                match (&expected, answer) {
                    (Expected::Duplicate { sequence }, Err(CommandError::Duplicate { sequence: found })) => {
                        prop_assert_eq!(*sequence, found);
                    }
                    (Expected::Rejected, Err(CommandError::Rejected(Rejected))) => {}
                    (Expected::Accepted { sequence }, Ok(report)) => {
                        prop_assert_eq!(report.events.len(), 1);
                        prop_assert_eq!(report.events[0].sequence, *sequence);
                        prop_assert_eq!(report.events[0].command_id, ids[command_id]);
                    }
                    (expected, answer) => prop_assert!(false, "expected {expected:?}, got {answer:?}"),
                }
            }

            let outbox = journal.outbox::<Ledger>();
            let mut outbox_pairs = Vec::new();
            for entry in &outbox {
                outbox_pairs.push((entry.aggregate_id.clone(), entry.aggregate_sequence));
            }
            let mut distinct = outbox_pairs.clone();
            distinct.sort();
            distinct.dedup();
            prop_assert_eq!(distinct.len(), outbox_pairs.len(), "C4: no event has two tasks");

            let mut total_events = 0;
            for (ledger, key) in keys.iter().enumerate() {
                let events = journal.events::<Ledger>(key).await.unwrap();
                total_events += events.len();
                let model = &models[ledger];
                prop_assert_eq!(events.len(), model.events);

                // C1: the numbers run 1..N without a gap.
                let numbers: Vec<usize> = events.iter().map(|event| event.sequence).collect();
                prop_assert_eq!(numbers, (1..=events.len()).collect::<Vec<usize>>(), "C1");

                // C2: no command id twice.
                let mut event_ids: Vec<String> = events.iter().map(|event| event.command_id.to_string()).collect();
                event_ids.sort();
                event_ids.dedup();
                prop_assert_eq!(event_ids.len(), events.len(), "C2");

                // C6: the lookup gives the model's number, and the event with that number carries the id.
                for (command_id, sequence) in &model.applied {
                    let found = store.sequence_of_command(key, ids[*command_id]).await.unwrap();
                    prop_assert_eq!(found, Some(*sequence), "C6");
                    prop_assert_eq!(events[sequence - 1].command_id, ids[*command_id], "C6");
                }
                for (command_id, id) in ids.iter().enumerate() {
                    if !model.applied.contains_key(&command_id) {
                        prop_assert_eq!(store.sequence_of_command(key, *id).await.unwrap(), None, "C6");
                    }
                }

                // C3: the fold of the journal, the loaded aggregate and the model agree; a snapshot is a prefix fold.
                let fold = |count: usize| {
                    let mut ledger = Ledger::default();
                    for event in events.iter().take(count) {
                        ledger.apply(LedgerEvent::Delta(serde_json::from_str::<Delta>(&event.payload).unwrap()));
                    }
                    ledger
                };
                let folded = fold(events.len());
                prop_assert_eq!(folded.balance, model.balance, "C3");
                let context = store.load_aggregate(key).await.unwrap();
                prop_assert_eq!(context.aggregate(), &folded, "C3");
                if let Some(snapshot) = journal.snapshot::<Ledger>(key).await.unwrap() {
                    prop_assert_eq!(
                        snapshot.payload, serde_json::to_string(&fold(snapshot.last_sequence)).unwrap(),
                        "C3: the snapshot is the fold of its prefix"
                    );
                }

                // C4: one task per event, its id derived from the command id of that event.
                let tasks: Vec<_> = outbox.iter().filter(|entry| &entry.aggregate_id == key).collect();
                prop_assert_eq!(tasks.len(), events.len(), "C4");
                for (entry, event) in tasks.iter().zip(&events) {
                    prop_assert_eq!(entry.aggregate_sequence, event.sequence, "C4");
                    let causation = Causation {
                        command_id: event.command_id,
                        correlation_id: event.correlation_id,
                    };
                    prop_assert_eq!(
                        entry.task.id(),
                        causation.task_id(Ledger::TYPE, key, &TaskFormat::of::<Balance>(), 0),
                        "C4"
                    );
                }
            }
            prop_assert_eq!(outbox.len(), total_events, "C4: no orphan task");
            prop_assert_eq!(
                services.0.lock().unwrap().len(),
                decisions,
                "a repeat is decided exactly when its event is at or below the last snapshot"
            );
            Ok(())
        })?;
    }
}

/// A store over a journal in memory that records the calls of every attempt and yields after every load, so that
/// commands started at once really interleave on the one thread of a test's runtime.
#[derive(Clone)]
struct Yielding {
    inner: EventSourcedStore<MemoryEventRepository, Ledger>,
    calls: std::sync::Arc<std::sync::Mutex<Vec<&'static str>>>,
}

impl Yielding {
    fn record(&self, call: &'static str) {
        self.calls.lock().unwrap().push(call);
    }
}

impl AggregateStore<Ledger> for Yielding {
    type Context = cqrsx_core::journal::store::CommittedAggregate<Ledger>;

    async fn load_events(&self, id: &str) -> Result<Vec<EventEnvelope<Ledger>>, PersistenceError> {
        self.inner.load_events(id).await
    }

    async fn load_aggregate(&self, id: &str) -> Result<Self::Context, PersistenceError> {
        self.record("load");
        let context = self.inner.load_aggregate(id).await;
        tokio::task::yield_now().await;
        context
    }

    async fn sequence_of_command(&self, id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
        self.record("lookup");
        self.inner.sequence_of_command(id, command_id).await
    }

    async fn commit(
        &self,
        events: Vec<LedgerEvent>,
        context: Self::Context,
        stamp: EventStamp,
        tasks: &[NewTask],
    ) -> Result<Vec<EventEnvelope<Ledger>>, PersistenceError> {
        self.record("commit");
        self.inner.commit(events, context, stamp, tasks).await
    }
}

/// Scenario B6 without a race left to chance: one command id twice at once on one executor. The second command waits for
/// the aggregate's lock, and its load finds the event of the first: one write, no decision of its own and no lookup. The
/// control, two executors over one journal (two nodes, each with locks of its own): both load the empty ledger, the
/// second write is refused and its lookup finds the first.
#[tokio::test]
async fn one_command_id_twice_at_once_on_one_executor_waits_for_the_lock_and_is_recognised_at_its_load() {
    for shared in [true, false] {
        let store = Yielding {
            inner: EventSourcedStore::new(MemoryEventRepository::default()),
            calls: std::sync::Arc::default(),
        };
        let services = Services::default();
        let executor = || {
            std::sync::Arc::new(StoreCommandExecutor::new(
                store.clone(),
                services.clone(),
                no_delay(),
                LockLimits::default(),
            ))
        };
        let first_executor = executor();
        let second_executor = if shared { first_executor.clone() } else { executor() };
        let command_id = CommandId::generate();
        let first = tokio::spawn(async move { first_executor.execute(&"ledger".into(), command_id, Command::Adjust(5)).await });
        let second = tokio::spawn(async move {
            second_executor
                .execute(&"ledger".into(), command_id, Command::Adjust(5))
                .await
        });
        // Which of the two wins is the scheduler's choice: one is accepted as event 1, the other is its duplicate.
        let mut answers = Vec::new();
        for call in [first, second] {
            answers.push(match call.await.unwrap() {
                Ok(report) => Ok(report.events[0].sequence),
                Err(error) => Err(error),
            });
        }
        answers.sort_by_key(Result::is_err);
        assert_eq!(
            answers,
            [Ok(1), Err(CommandError::Duplicate { sequence: 1 })],
            "shared: {shared}"
        );
        let (calls, decisions) = (store.calls.lock().unwrap().clone(), services.0.lock().unwrap().len());
        if shared {
            assert_eq!((calls, decisions), (vec!["load", "commit", "load"], 1));
        } else {
            assert_eq!(
                (calls, decisions),
                (vec!["load", "load", "commit", "commit", "lookup"], 2),
                "the control: with an executor of its own the second command loads while the first decides"
            );
        }
        assert_eq!(store.inner.load_events("ledger").await.unwrap().len(), 1, "shared: {shared}");
    }
}

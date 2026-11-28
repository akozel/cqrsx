//! A command id the journal of an aggregate already holds, end to end in memory: a repeated id is a duplicate that
//! decides, plans and writes nothing, whatever mix of commands, rejections and snapshots came before it.
use crate::support::ledger::{Command, Delta, Ledger, Rejected, Services};
use cqrsx::{
    command::{
        CommandError,
        causation::Causation,
        executor::StoreCommandExecutor,
        locks::LockLimits,
        planner::{Decision, TaskPlanError, TaskPlanner},
        retry::AggregateConflictRetryPolicy,
    },
    domain::{aggregate::Aggregate, command::CommandId},
    journal::{AggregateContext, AggregateStore, repository::EventRepository, store::EventSourcedStore},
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
    /// Applies the operation to the model and says what the executor must answer.
    fn expect(&mut self, command_id: usize, value: i32) -> Expected {
        if let Some(&sequence) = self.applied.get(&command_id) {
            return Expected::Duplicate { sequence };
        }
        if self.balance + i64::from(value) < 0 {
            // A rejected id is not remembered: it may be decided again.
            return Expected::Rejected;
        }
        self.balance += i64::from(value);
        self.events += 1;
        self.applied.insert(command_id, self.events);
        Expected::Accepted { sequence: self.events }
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
                let expected = models[ledger].expect(command_id, value);
                let answer = executor.execute(&keys[ledger], ids[command_id], Command::Adjust(value)).await;
                match (&expected, answer) {
                    (Expected::Duplicate { sequence }, Err(CommandError::Duplicate { sequence: found })) => {
                        prop_assert_eq!(*sequence, found);
                    }
                    (Expected::Rejected, Err(CommandError::Rejected(Rejected))) => decisions += 1,
                    (Expected::Accepted { sequence }, Ok(report)) => {
                        decisions += 1;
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
                        ledger.apply(serde_json::from_value::<Delta>(event.payload.clone()).unwrap());
                    }
                    ledger
                };
                let folded = fold(events.len());
                prop_assert_eq!(folded.balance, model.balance, "C3");
                let context = store.load_aggregate(key).await.unwrap();
                prop_assert_eq!(context.aggregate(), &folded, "C3");
                if let Some(snapshot) = journal.snapshot::<Ledger>(key).await.unwrap() {
                    prop_assert_eq!(
                        snapshot.payload,
                        serde_json::to_value(fold(snapshot.last_sequence)).unwrap(),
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
                        causation_id: event.command_id.into(),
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
                "a duplicate is never decided"
            );
            Ok(())
        })?;
    }
}

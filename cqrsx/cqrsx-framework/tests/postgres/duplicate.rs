//! A command id the journal of an aggregate holds already, over the journal in memory and in PostgreSQL: the same
//! scenario gives the same answers and the same journal on every store, a repeat writes nothing (one whose event the
//! load read is not even decided), an accepted command reads nothing for the check, and the races of one command id on
//! one aggregate end with one event and a duplicate for everyone else.
#[path = "duplicate_in_flight.rs"]
mod in_flight;

use super::support::held::{Counted, Held, Pause, finished};
use super::*;
use cqrsx_core::{
    command::{
        CommandError, CommitReport,
        causation::Causation,
        executor::StoreCommandExecutor,
        locks::LockLimits,
        planner::{Decision, TaskPlanError, TaskPlanner},
        retry::AggregateConflictRetryPolicy,
    },
    journal::store::CommittedAggregate,
    memory::event_repository::MemoryEventRepository,
};
use cqrsx_framework::postgres::pool::StatementTimeout;
use proptest::{
    collection::vec,
    test_runner::{Config, TestRunner},
};
use std::{future::Future, num::NonZeroUsize};
use tokio::sync::Notify;

/// A command id of a name: the same in every run, so that two journals can be compared.
fn command(n: u128) -> CommandId {
    CommandId::from(Uuid::from_u128(n))
}

fn retry(attempts: usize) -> AggregateConflictRetryPolicy {
    AggregateConflictRetryPolicy::try_new(attempts, Duration::ZERO, Duration::ZERO, 0.0).unwrap()
}

/// How a command ended, by kind: the answers of two stores are compared, not their texts.
#[derive(Debug, PartialEq)]
enum Answer {
    Accepted { sequence: usize, tasks: usize },
    Rejected,
    Duplicate { sequence: usize },
    Conflict,
    Unavailable,
}

fn answer<A: Aggregate>(result: Result<CommitReport<A>, CommandError<A::Rejection>>) -> Answer {
    match result {
        Ok(report) => Answer::Accepted {
            sequence: report.events[0].sequence,
            tasks: report.tasks.len(),
        },
        Err(CommandError::Rejected(_)) => Answer::Rejected,
        Err(CommandError::Duplicate { sequence }) => Answer::Duplicate { sequence },
        Err(CommandError::Conflict) => Answer::Conflict,
        Err(CommandError::Unavailable) => Answer::Unavailable,
    }
}

fn accepted(sequence: usize) -> Answer {
    Answer::Accepted { sequence, tasks: 0 }
}

fn duplicate(sequence: usize) -> Answer {
    Answer::Duplicate { sequence }
}

/// The executor of `A` over `repository`, snapshots every `snapshot_every` events.
type Node<R, A> = StoreCommandExecutor<A, EventSourcedStore<R, A>>;

fn node<R: EventRepository + Clone + 'static, A: Aggregate<Rules = ()> + 'static>(
    repository: &R,
    snapshot_every: usize,
) -> Node<R, A> {
    let store = EventSourcedStore::new(repository.clone()).with_snapshots(NonZeroUsize::new(snapshot_every).unwrap());
    StoreCommandExecutor::new(store, (), retry(3), LockLimits::default())
}

/// One task per decision: the value the command added. Counts its plans.
#[derive(Clone, Default)]
struct DeltaPlanner {
    plans: Arc<AtomicUsize>,
}

impl TaskPlanner<Ledger> for DeltaPlanner {
    fn plan(&self, decision: &Decision<'_, Ledger>) -> Result<Vec<NewTask>, TaskPlanError> {
        self.plans.fetch_add(1, Ordering::SeqCst);
        Ok(vec![NewTask::try_new(DummyTaskV1 {
            value: decision.event.0.to_string(),
        })?])
    }
}

/// The id the core derives for the task of the command `command_id` on the ledger `id`.
fn task_id(id: &str, command_id: CommandId) -> Uuid {
    Causation {
        command_id,
        correlation_id: command_id,
    }
    .task_id(Ledger::TYPE, id, &format(), 0)
}

/// What a journal answered to the scenario and what it holds afterwards.
#[derive(Debug, PartialEq)]
struct Journal {
    answers: Vec<(&'static str, Answer)>,
    /// `(type, aggregate, sequence, command)` of every event, by aggregate and type in order.
    events: Vec<(&'static str, String, usize, CommandId)>,
    /// `(aggregate, last sequence, revision)` of every snapshot of a ledger.
    snapshots: Vec<(String, usize, usize)>,
    /// `(aggregate, sequence of the event, id)` of every task.
    tasks: Vec<(String, usize, Uuid)>,
}

/// The commands of a scenario on ledgers, with the answer to each.
struct Session<R: EventRepository> {
    ledgers: Node<R, Ledger>,
    answers: Vec<(&'static str, Answer)>,
}

impl<R: EventRepository + Clone + 'static> Session<R> {
    fn new(ledgers: Node<R, Ledger>) -> Self {
        Self {
            ledgers,
            answers: Vec::new(),
        }
    }

    async fn run(&mut self, what: &'static str, id: &str, command_id: CommandId, value: i32) {
        let result = self.ledgers.execute(&id.to_owned(), command_id, value).await;
        self.answers.push((what, answer(result)));
    }
}

async fn snapshot_of(repository: &impl EventRepository, id: &str) -> Option<(usize, usize)> {
    let snapshot = repository.snapshot::<Ledger>(id).await.unwrap();
    snapshot.map(|snapshot| (snapshot.last_sequence, snapshot.revision))
}

/// What the journal holds of the ledgers `ids` and of the other type under the same ids.
async fn journal_of(
    repository: &impl EventRepository,
    ids: &[&str],
    answers: Vec<(&'static str, Answer)>,
    tasks: Vec<(String, usize, Uuid)>,
) -> Journal {
    let (mut events, mut snapshots) = (Vec::new(), Vec::new());
    for id in ids {
        for event in repository.events::<Ledger>(id).await.unwrap() {
            events.push((Ledger::TYPE, event.aggregate_id, event.sequence, event.command_id));
        }
        for event in repository.events::<OtherLedger>(id).await.unwrap() {
            events.push((OtherLedger::TYPE, event.aggregate_id, event.sequence, event.command_id));
        }
        if let Some((last_sequence, revision)) = snapshot_of(repository, id).await {
            snapshots.push(((*id).to_owned(), last_sequence, revision));
        }
    }
    Journal {
        answers,
        events,
        snapshots,
        tasks,
    }
}

/// The invariants of the journal of the ledgers `ids` (C1, C2, C3, C6): numbers 1..N, a command once per aggregate, the
/// fold of the events is the loaded aggregate and the snapshot is the fold of its prefix, the lookup of a command finds
/// its event. A balance is never negative. Returns the events of every ledger.
async fn assert_invariants<R: EventRepository + Clone + 'static>(repository: &R, ids: &[String]) -> Vec<Vec<SerializedEvent>> {
    let store = EventSourcedStore::<_, Ledger>::new(repository.clone()).with_snapshots(NonZeroUsize::MIN);
    let mut all = Vec::new();
    for id in ids {
        let events = repository.events::<Ledger>(id).await.unwrap();
        let sequences: Vec<usize> = events.iter().map(|event| event.sequence).collect();
        assert_eq!(sequences, (1..=events.len()).collect::<Vec<_>>(), "C1 of {id}");
        let commands: HashSet<CommandId> = events.iter().map(|event| event.command_id).collect();
        assert_eq!(commands.len(), events.len(), "C2 of {id}");
        let deltas: Vec<i32> = events
            .iter()
            .map(|event| serde_json::from_str::<Delta>(&event.payload).unwrap().0)
            .collect();
        let mut balance = 0_i64;
        for delta in &deltas {
            balance += i64::from(*delta);
            assert!(balance >= 0, "the balance of {id} is never negative");
        }
        let loaded = store.load_aggregate(id).await.unwrap();
        assert_eq!(
            loaded.aggregate,
            Ledger(deltas.clone()),
            "C3 of {id}: the loaded aggregate is the fold"
        );
        assert_eq!(loaded.last_sequence, events.len(), "C3 of {id}");
        if let Some(snapshot) = repository.snapshot::<Ledger>(id).await.unwrap() {
            let prefix = Ledger(deltas[..snapshot.last_sequence].to_vec());
            assert_eq!(
                snapshot.payload,
                serde_json::to_string(&prefix).unwrap(),
                "C3 of {id}: the snapshot is the fold of its prefix"
            );
        }
        for event in &events {
            let found = repository.sequence_of_command::<Ledger>(id, event.command_id).await.unwrap();
            assert_eq!(found, Some(event.sequence), "C6 of {id}");
        }
        all.push(events);
    }
    all
}

fn strings(ids: &[&str]) -> Vec<String> {
    ids.iter().map(|id| (*id).to_owned()).collect()
}

/// The one scenario of repeated command ids with snapshots every second event (A1–A8, A10, A11, D2, D3), run over every
/// journal.
async fn the_scenario_of_repeated_commands<R: EventRepository + Clone + 'static>(repository: &R) -> Journal {
    let (x, y, z, w) = (command(1), command(2), command(3), command(4));
    let (r, s, t, u, v) = (command(5), command(6), command(7), command(8), command(9));
    let mut session = Session::new(node(repository, 2));
    // A11, A1, A4: the first command of an aggregate, again, and again with another value that must not be applied.
    session.run("x on a", "a", x, 5).await;
    session.run("x again on a", "a", x, 5).await;
    session.run("x with another value on a", "a", x, 9).await;
    // The snapshot at event 2; X is below it, Z after it.
    session.run("y on a", "a", y, 1).await;
    session.run("z on a", "a", z, 1).await;
    assert_eq!(snapshot_of(repository, "a").await, Some((2, 1)));
    // A2, A3, D3: the repeat of a command below the snapshot, at it and in the tail names its own event, and leaves
    // the snapshot as it was (D2).
    session.run("x after y and z", "a", x, 5).await;
    session.run("y after z", "a", y, 1).await;
    session.run("z in the tail", "a", z, 1).await;
    // The repeat of X whose rules refuse it, where a write would carry the snapshot (three events, the next is the
    // fourth) and where it would not (four events): the journal tells the attempt that wrote nothing that X is taken.
    session.run("x refused before the second snapshot", "a", x, -100).await;
    assert_eq!(
        snapshot_of(repository, "a").await,
        Some((2, 1)),
        "the repeats leave the snapshot"
    );
    session.run("w on a", "a", w, 1).await;
    assert_eq!(snapshot_of(repository, "a").await, Some((4, 2)));
    session.run("x after the second snapshot", "a", x, 5).await;
    assert_eq!(snapshot_of(repository, "a").await, Some((4, 2)), "D2");
    session.run("x refused after the second snapshot", "a", x, -100).await;
    assert_eq!(snapshot_of(repository, "a").await, Some((4, 2)), "D2");
    // A7: a refusal is no event, so the same refusal comes again.
    session.run("r refused", "r", r, -100).await;
    session.run("r refused again", "r", r, -100).await;
    // A8: refused on an empty ledger, then the state changes and the same command is accepted once.
    session.run("s refused", "s", s, -3).await;
    session.run("t on s", "s", t, 5).await;
    session.run("s accepted now", "s", s, -3).await;
    session.run("s again", "s", s, -3).await;
    // A10: the same content under two ids is two events.
    session.run("u on t", "t", u, 1).await;
    session.run("v on t", "t", v, 1).await;
    // A5, A6: one id on another aggregate and on an aggregate of another type with the same id.
    session.run("x on b", "b", x, 1).await;
    let others = node::<R, OtherLedger>(repository, 2);
    let other = |result| answer::<OtherLedger>(result);
    let mut answers = std::mem::take(&mut session.answers);
    answers.push((
        "x on a of the other type",
        other(others.execute(&"a".to_owned(), x, ()).await),
    ));
    answers.push((
        "x again on a of the other type",
        other(others.execute(&"a".to_owned(), x, ()).await),
    ));

    let ids = ["a", "b", "r", "s", "t"];
    assert_invariants(repository, &strings(&ids)).await;
    journal_of(repository, &ids, answers, Vec::new()).await
}

#[tokio::test]
async fn a_repeated_command_id_answers_the_same_and_leaves_the_same_journal_in_memory_and_in_both_postgres_repositories() {
    let expected = Journal {
        answers: vec![
            ("x on a", accepted(1)),
            ("x again on a", duplicate(1)),
            ("x with another value on a", duplicate(1)),
            ("y on a", accepted(2)),
            ("z on a", accepted(3)),
            ("x after y and z", duplicate(1)),
            ("y after z", duplicate(2)),
            ("z in the tail", duplicate(3)),
            ("x refused before the second snapshot", duplicate(1)),
            ("w on a", accepted(4)),
            ("x after the second snapshot", duplicate(1)),
            ("x refused after the second snapshot", duplicate(1)),
            ("r refused", Answer::Rejected),
            ("r refused again", Answer::Rejected),
            ("s refused", Answer::Rejected),
            ("t on s", accepted(1)),
            ("s accepted now", accepted(2)),
            ("s again", duplicate(2)),
            ("u on t", accepted(1)),
            ("v on t", accepted(2)),
            ("x on b", accepted(1)),
            ("x on a of the other type", accepted(1)),
            ("x again on a of the other type", duplicate(1)),
        ],
        events: [
            (Ledger::TYPE, "a", 1, 1),
            (OtherLedger::TYPE, "a", 1, 1),
            (Ledger::TYPE, "a", 2, 2),
            (Ledger::TYPE, "a", 3, 3),
            (Ledger::TYPE, "a", 4, 4),
            (Ledger::TYPE, "b", 1, 1),
            (Ledger::TYPE, "s", 1, 7),
            (Ledger::TYPE, "s", 2, 6),
            (Ledger::TYPE, "t", 1, 8),
            (Ledger::TYPE, "t", 2, 9),
        ]
        .into_iter()
        .map(|(kind, id, sequence, n)| (kind, id.to_owned(), sequence, command(n)))
        .collect(),
        snapshots: vec![("a".into(), 4, 2), ("s".into(), 2, 1), ("t".into(), 2, 1)],
        tasks: Vec::new(),
    };
    let mut in_memory = the_scenario_of_repeated_commands(&MemoryEventRepository::default()).await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    let mut in_postgres = the_scenario_of_repeated_commands(&PostgresEventRepository::new(plain.pool.clone())).await;
    let mut in_postgres_with_outbox =
        the_scenario_of_repeated_commands(&PostgresEventRepositoryWithOutbox::new(with_outbox.pool.clone())).await;
    // The events of one aggregate come in order of their sequence, and the order across the aggregates is not the
    // contract of a store: both are put in one order before they are compared.
    let mut expected = expected;
    for journal in [&mut in_memory, &mut in_postgres, &mut in_postgres_with_outbox, &mut expected] {
        journal
            .events
            .sort_by(|left, right| (&left.1, left.0, left.2).cmp(&(&right.1, right.0, right.2)));
    }
    assert_eq!(in_memory, expected);
    assert_eq!(in_postgres, expected);
    assert_eq!(in_postgres_with_outbox, expected);
    plain.close().await;
    with_outbox.close().await;
}

/// The scenario of a repeat that would plan tasks and snapshot every event (A9, C4, D1): the journal, the snapshots and
/// the outbox are as before the repeat, byte for byte as `state` reads them. `tasks` reads the outbox.
async fn the_scenario_of_repeats_with_tasks<R: EventRepository + Clone + 'static>(
    repository: &R,
    state: impl AsyncFn() -> String,
    tasks: impl AsyncFn() -> Vec<(String, usize, Uuid)>,
) -> Journal {
    let (x, y) = (command(1), command(2));
    let planner = DeltaPlanner::default();
    let mut session = Session::new(node(repository, 1).with_task_planner(planner.clone()));
    session.run("x on p", "p", x, 1).await;
    let before = state().await;
    // With a snapshot after every event the load reads no event, and X lies on the snapshot: the repeat is decided and
    // planned, and the write it makes is refused.
    session.run("x again on p", "p", x, 7).await;
    assert_eq!(planner.plans.load(Ordering::SeqCst), 2, "the repeat was decided and planned");
    assert_eq!(state().await, before, "A9: a repeat writes no event, snapshot or task");
    assert_eq!(snapshot_of(repository, "p").await, Some((1, 1)), "D1: no second snapshot");
    session.run("y on p", "p", y, 1).await;
    let before = state().await;
    session.run("x after y", "p", x, 1).await;
    session.run("y again", "p", y, 1).await;
    assert_eq!(planner.plans.load(Ordering::SeqCst), 5, "both repeats were planned");
    assert_eq!(
        state().await,
        before,
        "A9: the repeats of both commands write nothing, not a task"
    );
    // The same command id on another aggregate is a command of its own with a task of its own.
    session.run("x on q", "q", x, 1).await;
    assert_invariants(repository, &strings(&["p", "q"])).await;
    let answers = std::mem::take(&mut session.answers);
    journal_of(repository, &["p", "q"], answers, tasks().await).await
}

#[tokio::test]
async fn a_repeated_command_id_plans_and_writes_nothing_in_memory_and_in_postgres_with_an_outbox() {
    let expected = Journal {
        answers: vec![
            ("x on p", Answer::Accepted { sequence: 1, tasks: 1 }),
            ("x again on p", duplicate(1)),
            ("y on p", Answer::Accepted { sequence: 2, tasks: 1 }),
            ("x after y", duplicate(1)),
            ("y again", duplicate(2)),
            ("x on q", Answer::Accepted { sequence: 1, tasks: 1 }),
        ],
        events: [("p", 1, 1), ("p", 2, 2), ("q", 1, 1)]
            .into_iter()
            .map(|(id, sequence, n)| (Ledger::TYPE, id.to_owned(), sequence, command(n)))
            .collect(),
        snapshots: vec![("p".into(), 2, 2), ("q".into(), 1, 1)],
        tasks: [("p", 1, 1), ("p", 2, 2), ("q", 1, 1)]
            .into_iter()
            .map(|(id, sequence, n)| (id.to_owned(), sequence, task_id(id, command(n))))
            .collect(),
    };
    let memory = MemoryEventRepository::default();
    let in_memory = the_scenario_of_repeats_with_tasks(
        &memory,
        async || {
            let mut state = String::new();
            for id in ["p", "q"] {
                let events = memory.events::<Ledger>(id).await.unwrap();
                state += &format!("{events:?}{:?}", memory.snapshot::<Ledger>(id).await.unwrap());
            }
            state + &format!("{:?}", memory.outbox::<Ledger>())
        },
        async || {
            let mut tasks: Vec<(String, usize, Uuid)> = memory
                .outbox::<Ledger>()
                .into_iter()
                .map(|entry| (entry.aggregate_id, entry.aggregate_sequence, entry.task.id()))
                .collect();
            tasks.sort_by(|left, right| (&left.0, left.1).cmp(&(&right.0, right.1)));
            tasks
        },
    )
    .await;
    let db = Database::new().await;
    let in_postgres = the_scenario_of_repeats_with_tasks(
        &PostgresEventRepositoryWithOutbox::new(db.pool.clone()),
        async || database_state(&db.pool).await.to_string(),
        async || {
            let rows: Vec<(String, i64, Uuid)> = sqlx::query_as(
                "SELECT aggregate_id, aggregate_sequence, id FROM transactional_outbox ORDER BY aggregate_id, aggregate_sequence",
            )
            .fetch_all(&db.pool)
            .await
            .unwrap();
            rows.into_iter()
                .map(|(id, sequence, task)| (id, usize::try_from(sequence).unwrap(), task))
                .collect()
        },
    )
    .await;
    assert_eq!(in_memory, expected);
    assert_eq!(in_postgres, expected);
    db.close().await;
}

/// E1: the write of X does not get through (the table is locked, the statement times out): the command is unavailable, the
/// journal holds nothing of it, and once the lock is gone X is applied once and its repeat is a duplicate.
#[tokio::test]
async fn a_write_that_times_out_leaves_no_event_and_the_repeat_applies_the_command_once() {
    let db = Database::new().await;
    let short = pool_with(
        &db,
        PgPoolOptions::new().max_connections(2),
        StatementTimeout::Custom(Duration::from_millis(300)),
    )
    .await;
    let x = command(1);
    let timing_out = executor_with::<Ledger>(&short, 2, retry(1), ());
    let before = database_state(&db.pool).await;
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE events IN SHARE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    assert_eq!(answer(timing_out.execute(&"e1".into(), x, 1).await), Answer::Unavailable);
    gate.rollback().await.unwrap();
    assert_eq!(database_state(&db.pool).await, before, "nothing of X was written");

    let healthy = executor_with::<Ledger>(&db.pool, 2, retry(1), ());
    assert_eq!(answer(healthy.execute(&"e1".into(), x, 1).await), accepted(1));
    assert_eq!(answer(healthy.execute(&"e1".into(), x, 1).await), duplicate(1));
    assert_eq!(
        answer(timing_out.execute(&"e1".into(), x, 1).await),
        duplicate(1),
        "from any node"
    );
    assert_eq!(
        assert_invariants(&PostgresEventRepository::new(db.pool.clone()), &strings(&["e1"])).await[0].len(),
        1
    );
    short.close().await;
    db.close().await;
}

/// E5: the write of the event and its tasks fails on the outbox: neither is written, and once the fault is gone X is
/// applied once and its repeat is a duplicate.
#[tokio::test]
async fn a_write_that_fails_on_the_outbox_leaves_no_event_and_the_repeat_applies_the_command_once() {
    let db = Database::new().await;
    let node = || executor_with::<Ledger>(&db.pool, 1, retry(1), ()).with_task_planner(DeltaPlanner::default());
    let x = command(1);
    sqlx::query("ALTER TABLE transactional_outbox ADD CONSTRAINT outbox_refuses_tasks CHECK (false)")
        .execute(&db.pool)
        .await
        .unwrap();
    let before = database_state(&db.pool).await;
    assert_eq!(answer(node().execute(&"e5".into(), x, 1).await), Answer::Unavailable);
    assert_eq!(
        database_state(&db.pool).await,
        before,
        "neither the event nor its snapshot nor a task"
    );
    sqlx::query("ALTER TABLE transactional_outbox DROP CONSTRAINT outbox_refuses_tasks")
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        answer(node().execute(&"e5".into(), x, 1).await),
        Answer::Accepted { sequence: 1, tasks: 1 }
    );
    let applied = database_state(&db.pool).await;
    assert_eq!(answer(node().execute(&"e5".into(), x, 1).await), duplicate(1));
    assert_eq!(database_state(&db.pool).await, applied);
    db.close().await;
}

/// The gate of a node: the first commit of the node stops before the write, tells the test it stands there and goes on
/// when the test opens the gate.
#[derive(Default)]
struct Gate {
    reached: Notify,
    open: Notify,
}

/// The store of a node that counts its loads, lookups and commits and holds its first commit at the gate: the window
/// between the load of a command and its write, made to last.
struct Gated {
    inner: EventSourcedStore<PostgresEventRepositoryWithOutbox, Ledger>,
    loads: Arc<AtomicUsize>,
    lookups: Arc<AtomicUsize>,
    commits: Arc<AtomicUsize>,
    gate: Arc<Gate>,
}

impl AggregateStore<Ledger> for Gated {
    type Context = CommittedAggregate<Ledger>;

    async fn load_events(&self, id: &str) -> Result<Vec<EventEnvelope<Ledger>>, PersistenceError> {
        self.inner.load_events(id).await
    }

    async fn load_aggregate(&self, id: &str) -> Result<Self::Context, PersistenceError> {
        self.loads.fetch_add(1, Ordering::SeqCst);
        self.inner.load_aggregate(id).await
    }

    async fn sequence_of_command(&self, id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        self.inner.sequence_of_command(id, command_id).await
    }

    async fn commit(
        &self,
        events: Vec<Delta>,
        context: Self::Context,
        stamp: EventStamp,
        tasks: &[NewTask],
    ) -> Result<Vec<EventEnvelope<Ledger>>, PersistenceError> {
        if self.commits.fetch_add(1, Ordering::SeqCst) == 0 {
            self.gate.reached.notify_one();
            self.gate.open.notified().await;
        }
        self.inner.commit(events, context, stamp, tasks).await
    }
}

/// How the first node of a window ended and what it did.
#[derive(Debug, PartialEq)]
struct Window {
    first: Answer,
    second: Answer,
    loads: usize,
    lookups: usize,
    commits: usize,
}

async fn within<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), future)
        .await
        .expect("the step ends in time")
}

/// The window between the load and the write (B4, B5): node 1, with `attempts` attempts, loads the ledger `id`, finds no
/// `first` in it, decides and stands at the gate before its write; node 2 runs `second` to the end; the gate opens and
/// node 1 writes.
async fn run_window(
    pool: &PgPool,
    snapshot_every: usize,
    attempts: usize,
    id: &str,
    first: (CommandId, i32),
    second: (CommandId, i32),
) -> Window {
    let (loads, lookups, commits, gate) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Gate::default()),
    );
    let store = EventSourcedStore::new(PostgresEventRepositoryWithOutbox::new(pool.clone()))
        .with_snapshots(NonZeroUsize::new(snapshot_every).unwrap());
    let node_1 = StoreCommandExecutor::new(
        Gated {
            inner: store,
            loads: loads.clone(),
            lookups: lookups.clone(),
            commits: commits.clone(),
            gate: gate.clone(),
        },
        (),
        retry(attempts),
        LockLimits::default(),
    );
    let node_2 = executor_with::<Ledger>(pool, snapshot_every, retry(2), ());
    let owned = id.to_owned();
    let call = tokio::spawn(async move { answer(node_1.execute(&owned, first.0, first.1).await) });
    within(gate.reached.notified()).await;
    let second = answer(node_2.execute(&id.to_owned(), second.0, second.1).await);
    gate.open.notify_one();
    let first = within(call).await.unwrap();
    Window {
        first,
        second,
        loads: loads.load(Ordering::SeqCst),
        lookups: lookups.load(Ordering::SeqCst),
        commits: commits.load(Ordering::SeqCst),
    }
}

/// B4 (with B1 and B8): the node that stood in the window and lost a race for the same command id looks the id up after
/// the refused write, finds the command and answers a duplicate in the same attempt, with one attempt as with two;
/// B5: when the winner wrote another command, the lookup finds nothing, the node retries, decides again on the new state
/// and writes its own event after it, or is refused by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_lost_the_race_in_the_window_answers_a_duplicate_without_a_retry_or_decides_again_for_another_command() {
    let db = Database::new().await;
    let repository = PostgresEventRepository::new(db.pool.clone());
    let (x, y) = (command(1), command(2));

    // B4: the other node wrote X in the window; the duplicate needs no second attempt.
    for (attempts, id) in [(2, "b4"), (1, "b4-one-attempt")] {
        let window = run_window(&db.pool, 2, attempts, id, (x, 1), (x, 1)).await;
        assert_eq!(
            window,
            Window {
                first: duplicate(1),
                second: accepted(1),
                loads: 1,
                lookups: 1,
                commits: 1
            },
            "{attempts} attempts: one load, one refused write, one lookup, no retry"
        );
        assert_eq!(assert_invariants(&repository, &strings(&[id])).await[0].len(), 1);
    }

    // B5: the other node wrote Y; the lookup finds no X, the retry decides X again on the state after Y and writes event 2.
    let window = run_window(&db.pool, 2, 2, "b5", (x, 1), (y, 1)).await;
    assert_eq!(
        window,
        Window {
            first: accepted(2),
            second: accepted(1),
            loads: 2,
            lookups: 1,
            commits: 2
        }
    );
    let events = assert_invariants(&repository, &strings(&["b5"])).await.remove(0);
    let commands: Vec<CommandId> = events.iter().map(|event| event.command_id).collect();
    assert_eq!(commands, [y, x]);

    // The retry decides on the state after the winner: a debit that the first state allowed and the second does not is
    // refused, its rejection looks the id up once more, and nothing of it is written.
    repository
        .persist::<Ledger>(&[event_for("b5-debit", 1, 1)], None)
        .await
        .unwrap();
    let window = run_window(&db.pool, 2, 2, "b5-debit", (x, -1), (y, -1)).await;
    assert_eq!(
        window,
        Window {
            first: Answer::Rejected,
            second: accepted(2),
            loads: 2,
            lookups: 2,
            commits: 1
        }
    );
    assert_eq!(assert_invariants(&repository, &strings(&["b5-debit"])).await[0].len(), 2);
    db.close().await;
}

/// B7: the same window with a snapshot in every write and the keys of the tables under other names: the conflict is
/// recognised by what it is, the loser looks the id up and answers a duplicate without a retry, and the database holds
/// one event and one snapshot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_race_with_a_first_snapshot_and_renamed_keys_leaves_one_event_and_one_snapshot() {
    let db = Database::new().await;
    sqlx::raw_sql(
        "ALTER TABLE events RENAME CONSTRAINT events_pkey TO pk_events; \
         ALTER TABLE snapshots RENAME CONSTRAINT snapshots_pkey TO pk_snapshots; \
         ALTER INDEX events_command_idx RENAME TO ix_commands_of_events",
    )
    .execute(&db.pool)
    .await
    .unwrap();
    let x = command(1);
    let window = run_window(&db.pool, 1, 2, "b7", (x, 1), (x, 1)).await;
    assert_eq!(
        window,
        Window {
            first: duplicate(1),
            second: accepted(1),
            loads: 1,
            lookups: 1,
            commits: 1
        }
    );
    let state = database_state(&db.pool).await;
    assert_eq!(state["events"].as_array().unwrap().len(), 1);
    let snapshots = state["snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(
        (snapshots[0]["last_sequence"].clone(), snapshots[0]["revision"].clone()),
        (json!(1), json!(1))
    );
    assert_invariants(&PostgresEventRepository::new(db.pool.clone()), &strings(&["b7"])).await;
    db.close().await;
}

/// The calls of an attempt to the journal's port, as [`Counting`] saw them.
#[derive(Clone, Default)]
struct Calls {
    snapshots: Arc<AtomicUsize>,
    events: Arc<AtomicUsize>,
    lookups: Arc<AtomicUsize>,
    persists: Arc<AtomicUsize>,
}

/// What [`Calls`] counted: reads of the snapshot, reads of the events (all of them, or those after the snapshot), lookups
/// of a command id and writes.
#[derive(Debug, PartialEq)]
struct Counts {
    snapshots: usize,
    events: usize,
    lookups: usize,
    persists: usize,
}

impl Calls {
    /// What was counted since the last call; the counters start again.
    fn take(&self) -> Counts {
        let take = |counter: &AtomicUsize| counter.swap(0, Ordering::SeqCst);
        Counts {
            snapshots: take(&self.snapshots),
            events: take(&self.events),
            lookups: take(&self.lookups),
            persists: take(&self.persists),
        }
    }
}

/// A journal that counts the calls of the port the aggregate store makes and delegates everything. Over PostgreSQL every
/// call of the port is one statement. A write counts once: the store writes through `persist_with_tasks`, which
/// goes on to the inner repository's own, so `persist` is not counted again.
#[derive(Clone)]
struct Counting<R> {
    inner: R,
    calls: Calls,
}

impl<R: EventRepository> EventRepository for Counting<R> {
    async fn events<A: Aggregate>(&self, aggregate_id: &str) -> Result<Vec<SerializedEvent>, PersistenceError> {
        self.calls.events.fetch_add(1, Ordering::SeqCst);
        self.inner.events::<A>(aggregate_id).await
    }

    async fn events_after<A: Aggregate>(
        &self,
        aggregate_id: &str,
        after_sequence: usize,
    ) -> Result<Vec<SerializedEvent>, PersistenceError> {
        self.calls.events.fetch_add(1, Ordering::SeqCst);
        self.inner.events_after::<A>(aggregate_id, after_sequence).await
    }

    async fn snapshot<A: Aggregate>(&self, aggregate_id: &str) -> Result<Option<SerializedSnapshot>, PersistenceError> {
        self.calls.snapshots.fetch_add(1, Ordering::SeqCst);
        self.inner.snapshot::<A>(aggregate_id).await
    }

    async fn sequence_of_command<A: Aggregate>(
        &self,
        aggregate_id: &str,
        command_id: CommandId,
    ) -> Result<Option<usize>, PersistenceError> {
        self.calls.lookups.fetch_add(1, Ordering::SeqCst);
        self.inner.sequence_of_command::<A>(aggregate_id, command_id).await
    }

    async fn persist<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<SerializedSnapshot>,
    ) -> Result<(), PersistenceError> {
        self.calls.persists.fetch_add(1, Ordering::SeqCst);
        self.inner.persist::<A>(events, snapshot_update).await
    }

    async fn persist_with_tasks<A: Aggregate>(
        &self,
        events: &[SerializedEvent],
        snapshot_update: Option<SerializedSnapshot>,
        tasks: &[NewTask],
    ) -> Result<(), PersistenceError> {
        self.calls.persists.fetch_add(1, Ordering::SeqCst);
        self.inner.persist_with_tasks::<A>(events, snapshot_update, tasks).await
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

/// The guard of the price of the check, over one journal: the calls of an attempt to the port in each situation, with
/// snapshots every second event. An accepted command reads the snapshot and the events after it and writes: no lookup;
/// the lookup is made only by an attempt that wrote nothing. `state` reads everything the journal holds: the rows
/// where a refused write would have carried a snapshot or not leave it as it was.
async fn the_calls_of_an_attempt_in_each_situation<R: EventRepository + Clone + 'static>(
    repository: &R,
    state: impl AsyncFn() -> String,
) {
    let calls = Calls::default();
    let counting = Counting {
        inner: repository.clone(),
        calls: calls.clone(),
    };
    let ledgers = node::<_, Ledger>(&counting, 2);
    let counts = |snapshots, events, lookups, persists| Counts {
        snapshots,
        events,
        lookups,
        persists,
    };
    // The first two commands of an aggregate, X and Y; the snapshot is at event 2.
    let (x, y, z) = (command(1), command(2), command(3));
    let run =
        async |id: &str, command_id: CommandId, value: i32| answer(ledgers.execute(&id.to_owned(), command_id, value).await);

    assert_eq!(run("three", x, 1).await, accepted(1));
    assert_eq!(calls.take(), counts(1, 1, 0, 1), "a new command, accepted");
    assert_eq!(run("three", y, 1).await, accepted(2));
    assert_eq!(
        calls.take(),
        counts(1, 1, 0, 1),
        "the next command, accepted, a snapshot in its write"
    );
    assert_eq!(run("three", z, 1).await, accepted(3));
    assert_eq!(calls.take(), counts(1, 1, 0, 1), "the command after the snapshot, accepted");

    assert_eq!(run("refused", x, -5).await, Answer::Rejected);
    assert_eq!(calls.take(), counts(1, 1, 1, 0), "a new command, refused by the rules");

    assert_eq!(run("three", z, 1).await, duplicate(3));
    assert_eq!(calls.take(), counts(1, 1, 0, 0), "a repeat whose event the load read");

    assert_eq!(run("three", x, -100).await, duplicate(1));
    assert_eq!(
        calls.take(),
        counts(1, 1, 1, 0),
        "a repeat older than the snapshot, refused by the rules"
    );

    // Three events: the write of a fourth would carry the snapshot of the fourth event.
    let before = state().await;
    assert_eq!(run("three", x, 1).await, duplicate(1));
    assert_eq!(
        calls.take(),
        counts(1, 1, 1, 1),
        "a repeat older than the snapshot, decided, its write refused with a snapshot"
    );
    assert_eq!(state().await, before, "the refused write took its snapshot with it");

    // Two events: the write of a third carries no snapshot.
    assert_eq!(run("two", x, 1).await, accepted(1));
    assert_eq!(run("two", y, 1).await, accepted(2));
    calls.take();
    let before = state().await;
    assert_eq!(run("two", x, 1).await, duplicate(1));
    assert_eq!(
        calls.take(),
        counts(1, 1, 1, 1),
        "a repeat older than the snapshot, decided, its write refused without a snapshot"
    );
    assert_eq!(state().await, before);
}

#[tokio::test]
async fn an_accepted_command_makes_no_lookup_and_a_repeat_looks_up_only_after_writing_nothing_in_every_journal() {
    let memory = MemoryEventRepository::default();
    the_calls_of_an_attempt_in_each_situation(&memory, async || {
        let mut state = String::new();
        for id in ["three", "two"] {
            let events = memory.events::<Ledger>(id).await.unwrap();
            state += &format!("{events:?}{:?}", memory.snapshot::<Ledger>(id).await.unwrap());
        }
        state
    })
    .await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    the_calls_of_an_attempt_in_each_situation(&PostgresEventRepository::new(plain.pool.clone()), async || {
        database_state(&plain.pool).await.to_string()
    })
    .await;
    the_calls_of_an_attempt_in_each_situation(
        &PostgresEventRepositoryWithOutbox::new(with_outbox.pool.clone()),
        async || database_state(&with_outbox.pool).await.to_string(),
    )
    .await;
    plain.close().await;
    with_outbox.close().await;
}

/// Runs `commands` on `nodes` at once, the command `i` on the node `nodes[i % nodes.len()]`, and answers them in order.
async fn together(nodes: &[Arc<PostgresExecutor<Ledger>>], id: &str, commands: &[(CommandId, i32)]) -> Vec<Answer> {
    let barrier = Arc::new(Barrier::new(commands.len()));
    let mut calls = JoinSet::new();
    for (index, (command_id, value)) in commands.iter().copied().enumerate() {
        let (node, barrier, id) = (nodes[index % nodes.len()].clone(), barrier.clone(), id.to_owned());
        calls.spawn(async move {
            barrier.wait().await;
            (index, answer(node.execute(&id, command_id, value).await))
        });
    }
    let mut answers = Vec::new();
    while let Some(done) = calls.join_next().await {
        answers.push(done.unwrap());
    }
    answers.sort_by_key(|(index, _)| *index);
    answers.into_iter().map(|(_, answer)| answer).collect()
}

/// B2, B3, B6: the same command id, or two ids, issued at once to one aggregate, over fresh aggregates in turn.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commands_issued_at_once_to_one_aggregate_apply_each_command_id_once() {
    let db = Database::new().await;
    let repository = PostgresEventRepository::new(db.pool.clone());
    let three = |attempts: usize| -> Vec<Arc<PostgresExecutor<Ledger>>> {
        (0..3)
            .map(|_| Arc::new(executor_with::<Ledger>(&db.pool, 2, retry(attempts), ())))
            .collect()
    };

    // B2: one command id twenty times on three nodes, one attempt each: one `Ok`, a duplicate of its event for the other
    // nineteen; a duplicate needs no second attempt.
    let nodes = three(1);
    for round in 0..4 {
        let id = format!("b2-{round}");
        let answers = together(&nodes, &id, &[(CommandId::generate(), 1); 20]).await;
        let accepted_count = answers
            .iter()
            .filter(|answer| matches!(answer, Answer::Accepted { .. }))
            .count();
        let duplicates = answers.iter().filter(|answer| **answer == duplicate(1)).count();
        assert_eq!((accepted_count, duplicates), (1, 19), "round {round}: {answers:?}");
        assert!(answers.contains(&accepted(1)), "round {round}");
        assert_eq!(assert_invariants(&repository, std::slice::from_ref(&id)).await[0].len(), 1);
    }

    // B3: two command ids at once on two nodes: both applied once, as events 1 and 2 in some order.
    let nodes = &three(2)[..2];
    for round in 0..6 {
        let id = format!("b3-{round}");
        let (x, y) = (CommandId::generate(), CommandId::generate());
        let answers = together(nodes, &id, &[(x, 1), (y, 1)]).await;
        let mut sequences: Vec<usize> = answers
            .iter()
            .map(|answer| match answer {
                Answer::Accepted { sequence, .. } => *sequence,
                other => panic!("round {round}: {other:?}"),
            })
            .collect();
        sequences.sort_unstable();
        assert_eq!(sequences, [1, 2], "round {round}");
        let events = assert_invariants(&repository, std::slice::from_ref(&id)).await.remove(0);
        let commands: HashSet<CommandId> = events.iter().map(|event| event.command_id).collect();
        assert_eq!(commands, HashSet::from([x, y]), "round {round}");
    }

    // B6: one node, one command id twice at once: its lock puts them in line, the second finds the command at its first
    // load, so there is one commit and no retry.
    for round in 0..4 {
        let id = format!("b6-{round}");
        let (loads, commits) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let gate = Arc::new(Gate::default());
        gate.open.notify_one();
        let store = EventSourcedStore::new(PostgresEventRepositoryWithOutbox::new(db.pool.clone()))
            .with_snapshots(NonZeroUsize::new(2).unwrap());
        let only = Arc::new(StoreCommandExecutor::new(
            Gated {
                inner: store,
                loads: loads.clone(),
                lookups: Arc::default(),
                commits: commits.clone(),
                gate,
            },
            (),
            retry(1),
            LockLimits::default(),
        ));
        let x = CommandId::generate();
        let barrier = Arc::new(Barrier::new(2));
        let mut calls = JoinSet::new();
        for _ in 0..2 {
            let (only, barrier, id) = (only.clone(), barrier.clone(), id.clone());
            calls.spawn(async move {
                barrier.wait().await;
                answer(only.execute(&id, x, 1).await)
            });
        }
        let mut answers = Vec::new();
        while let Some(done) = calls.join_next().await {
            answers.push(done.unwrap());
        }
        assert!(
            answers.contains(&accepted(1)) && answers.contains(&duplicate(1)),
            "round {round}: {answers:?}"
        );
        assert_eq!(
            (loads.load(Ordering::SeqCst), commits.load(Ordering::SeqCst)),
            (2, 1),
            "round {round}"
        );
        assert_eq!(assert_invariants(&repository, &[id]).await[0].len(), 1);
    }
    db.close().await;
}

/// One command of a wave: the ledger it goes to, which of the case's command ids it carries, its value.
type Op = (usize, usize, i32);

/// C7 over PostgreSQL: waves of one to three commands, the commands of a wave at once on different nodes, with command ids
/// repeated across waves and within them and values that the rules refuse. After the waves: the invariants of the journal;
/// a command id is accepted at most once on a ledger; a duplicate names the event with its id; nothing conflicts and nothing
/// is unavailable; the events of the journal are exactly the accepted commands.
async fn run_waves(pool: &PgPool, case: usize, waves: &[Vec<Op>]) {
    const LEDGERS: usize = 2;
    let nodes: Vec<Arc<PostgresExecutor<Ledger>>> = (0..3)
        .map(|_| Arc::new(executor_with::<Ledger>(pool, 2, retry(3), ())))
        .collect();
    let ids: Vec<String> = (0..LEDGERS).map(|ledger| format!("c7-{case}-{ledger}")).collect();
    let commands: Vec<CommandId> = (0..4).map(|_| CommandId::generate()).collect();
    let mut answers: Vec<(usize, usize, Answer)> = Vec::new();
    for wave in waves {
        let barrier = Arc::new(Barrier::new(wave.len()));
        let mut calls = JoinSet::new();
        for (index, &(ledger, command, value)) in wave.iter().enumerate() {
            let (node, barrier, id, command_id) = (nodes[index].clone(), barrier.clone(), ids[ledger].clone(), commands[command]);
            calls.spawn(async move {
                barrier.wait().await;
                (ledger, command, answer(node.execute(&id, command_id, value).await))
            });
        }
        while let Some(done) = calls.join_next().await {
            answers.push(done.unwrap());
        }
    }
    let repository = PostgresEventRepositoryWithOutbox::new(pool.clone());
    let journal = assert_invariants(&repository, &ids).await;
    let mut accepted_ids = HashSet::new();
    for (ledger, command, answer) in &answers {
        match answer {
            Answer::Accepted { sequence, .. } => {
                assert!(accepted_ids.insert((*ledger, *command)), "{answers:?}: accepted twice");
                assert_eq!(journal[*ledger][sequence - 1].command_id, commands[*command]);
            }
            Answer::Duplicate { sequence } => {
                assert_eq!(
                    journal[*ledger][sequence - 1].command_id,
                    commands[*command],
                    "C6: {answers:?}"
                );
            }
            Answer::Rejected => {}
            Answer::Conflict | Answer::Unavailable => panic!("{answer:?} in {answers:?}"),
        }
    }
    let written: HashSet<(usize, usize)> = journal
        .iter()
        .enumerate()
        .flat_map(|(ledger, events)| events.iter().map(move |event| (ledger, event.command_id)).collect::<Vec<_>>())
        .map(|(ledger, command_id)| (ledger, commands.iter().position(|known| *known == command_id).unwrap()))
        .collect();
    assert_eq!(written, accepted_ids, "the events are the accepted commands");
}

#[test]
fn random_waves_of_commands_with_repeated_ids_keep_every_invariant_over_postgres() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let db = runtime.block_on(Database::new());
    let case = AtomicUsize::new(0);
    let operations = (0..2_usize, 0..4_usize, -3..5_i32);
    let config = Config {
        cases: 32,
        max_shrink_iters: 0,
        failure_persistence: None,
        ..Config::default()
    };
    TestRunner::new(config)
        .run(&vec(vec(operations, 1..=3), 1..10), |waves| {
            let case = case.fetch_add(1, Ordering::SeqCst);
            runtime.block_on(run_waves(&db.pool, case, &waves));
            Ok(())
        })
        .unwrap();
    runtime.block_on(db.close());
}

/// One race of a held node with the other nodes: what the ledger held before, the command of the held node, where it
/// stood still and what the other nodes wrote there, one command after another, and what came of it.
struct Race {
    name: &'static str,
    snapshot_every: usize,
    attempts: usize,
    /// The commands accepted before the race, by name and value.
    given: &'static [(u128, i32)],
    /// The command of the held node.
    held: (u128, i32),
    /// Where the held node stood still, and what the other nodes wrote meanwhile: every command accepted.
    windows: &'static [(Pause, &'static [(u128, i32)])],
    answer: Answer,
    calls: Counted,
    /// The names of the commands of the events, in order, and the `(last sequence, revision)` of the snapshot.
    journal: &'static [u128],
    snapshot: Option<(usize, usize)>,
}

const fn calls(loads: usize, lookups: usize, commits: usize) -> Counted {
    Counted { loads, lookups, commits }
}

/// Runs every race on a ledger of its own over `repository`, `journal` naming the journal in the messages, and checks
/// what the held node answered and did, the journal and the snapshot of the ledger, and the invariants of the journal.
async fn run_races<R: EventRepository + Clone + 'static>(repository: &R, journal: &str, races: &[Race]) {
    for (index, race) in races.iter().enumerate() {
        let (id, name) = (format!("race-{index}"), race.name);
        let others = node::<R, Ledger>(repository, race.snapshot_every);
        for &(n, value) in race.given {
            others.execute(&id, command(n), value).await.unwrap();
        }
        let pauses: Vec<Pause> = race.windows.iter().map(|(pause, _)| *pause).collect();
        let held = Held::<R, Ledger>::new(repository, race.snapshot_every, race.attempts, (), &pauses);
        let call = held.start(&id, command(race.held.0), race.held.1);
        for (pause, written) in race.windows {
            held.reached(*pause).await;
            for &(n, value) in *written {
                let result = others.execute(&id, command(n), value).await;
                assert!(result.is_ok(), "{journal}, {name}: the other node writes {n}: {result:?}");
            }
            held.release(*pause);
        }
        assert_eq!(answer(finished(call).await), race.answer, "{journal}, {name}");
        assert_eq!(held.calls(), race.calls, "{journal}, {name}: loads, lookups, commits");
        let events = assert_invariants(repository, std::slice::from_ref(&id)).await.remove(0);
        let commands: Vec<CommandId> = events.iter().map(|event| event.command_id).collect();
        let expected: Vec<CommandId> = race.journal.iter().map(|n| command(*n)).collect();
        assert_eq!(commands, expected, "{journal}, {name}: the journal");
        assert_eq!(
            snapshot_of(repository, &id).await,
            race.snapshot,
            "{journal}, {name}: the snapshot"
        );
    }
}

/// Runs `races` over the journal in memory and over both PostgreSQL repositories, each on a database of its own.
async fn run_races_in_every_journal(races: &[Race]) {
    run_races(&MemoryEventRepository::default(), "memory", races).await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    run_races(&PostgresEventRepository::new(plain.pool.clone()), "postgres", races).await;
    run_races(
        &PostgresEventRepositoryWithOutbox::new(with_outbox.pool.clone()),
        "postgres with an outbox",
        races,
    )
    .await;
    plain.close().await;
    with_outbox.close().await;
}

/// The window between the load and the write, and between a rejection and its lookup, on every journal: what another
/// node wrote there (the same command id, another one, both in either order) decides whether the held node answers the
/// duplicate in the same attempt or tries again, with and without a snapshot in its refused write (the first snapshot, an
/// insert, or the next one, the update of a revision another node moved). X is 1, Y is 2, W is 3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn what_another_node_wrote_in_the_window_decides_between_the_duplicate_and_a_retry_alike_in_every_journal() {
    run_races_in_every_journal(&[
        Race {
            name: "X written by the other node",
            snapshot_every: 2,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(1, 1)])],
            answer: duplicate(1),
            calls: calls(1, 1, 1),
            journal: &[1],
            snapshot: None,
        },
        Race {
            name: "Y written by the other node",
            snapshot_every: 2,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(2, 1)])],
            answer: accepted(2),
            calls: calls(2, 1, 2),
            journal: &[2, 1],
            snapshot: Some((2, 1)),
        },
        Race {
            name: "Y written by the other node, the last attempt",
            snapshot_every: 2,
            attempts: 1,
            given: &[],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(2, 1)])],
            answer: Answer::Conflict,
            calls: calls(1, 1, 1),
            journal: &[2],
            snapshot: None,
        },
        Race {
            name: "Y and then X written by the other node",
            snapshot_every: 2,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(2, 1), (1, 1)])],
            answer: duplicate(2),
            calls: calls(1, 1, 1),
            journal: &[2, 1],
            snapshot: Some((2, 1)),
        },
        Race {
            name: "X and then Y written by the other node",
            snapshot_every: 2,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(1, 1), (2, 1)])],
            answer: duplicate(1),
            calls: calls(1, 1, 1),
            journal: &[1, 2],
            snapshot: Some((2, 1)),
        },
        Race {
            name: "a repeat of X older than the snapshot against Y",
            snapshot_every: 1,
            attempts: 3,
            given: &[(1, 1)],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(2, 1)])],
            answer: duplicate(1),
            calls: calls(1, 1, 1),
            journal: &[1, 2],
            snapshot: Some((2, 2)),
        },
        Race {
            name: "X with the first snapshot against X",
            snapshot_every: 1,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(1, 1)])],
            answer: duplicate(1),
            calls: calls(1, 1, 1),
            journal: &[1],
            snapshot: Some((1, 1)),
        },
        Race {
            name: "X with the first snapshot against Y",
            snapshot_every: 1,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(2, 1)])],
            answer: accepted(2),
            calls: calls(2, 1, 2),
            journal: &[2, 1],
            snapshot: Some((2, 2)),
        },
        Race {
            name: "X with the next snapshot against X",
            snapshot_every: 1,
            attempts: 3,
            given: &[(3, 1)],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(1, 1)])],
            answer: duplicate(2),
            calls: calls(1, 1, 1),
            journal: &[3, 1],
            snapshot: Some((2, 2)),
        },
        Race {
            name: "X with the next snapshot against Y",
            snapshot_every: 1,
            attempts: 3,
            given: &[(3, 1)],
            held: (1, 1),
            windows: &[(Pause::Commit(1), &[(2, 1)])],
            answer: accepted(3),
            calls: calls(2, 1, 2),
            journal: &[3, 2, 1],
            snapshot: Some((3, 3)),
        },
        // A rejection is decided on the state the load read; its lookup reads the journal as it is then.
        Race {
            name: "X refused, its lookup after X written by the other node",
            snapshot_every: 2,
            attempts: 3,
            given: &[],
            held: (1, -1),
            windows: &[(Pause::Lookup(1), &[(1, 1)])],
            answer: duplicate(1),
            calls: calls(1, 1, 0),
            journal: &[1],
            snapshot: None,
        },
        Race {
            name: "X refused, its lookup after Y written by the other node",
            snapshot_every: 2,
            attempts: 3,
            given: &[],
            held: (1, -1),
            windows: &[(Pause::Lookup(1), &[(2, 1)])],
            answer: Answer::Rejected,
            calls: calls(1, 1, 0),
            journal: &[2],
            snapshot: None,
        },
    ])
    .await;
}

/// A node lost the race to Y and tries again; before its next load another node writes X. The retry recognises X where
/// it lies: among the events its load read, with no decision and no lookup, or on the snapshot, by the lookup after its
/// refused write. Either way it is the duplicate of the event the other node wrote, and nothing more is written.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retry_after_a_lost_race_recognises_the_command_another_node_wrote_meanwhile_in_every_journal() {
    let windows: &[(Pause, &[(u128, i32)])] = &[(Pause::Commit(1), &[(2, 1)]), (Pause::Load(2), &[(1, 1)])];
    run_races_in_every_journal(&[
        Race {
            name: "X among the events the retry loads",
            snapshot_every: 3,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows,
            answer: duplicate(2),
            calls: calls(2, 1, 1),
            journal: &[2, 1],
            snapshot: None,
        },
        Race {
            name: "X on the snapshot the retry loads",
            snapshot_every: 1,
            attempts: 3,
            given: &[],
            held: (1, 1),
            windows,
            answer: duplicate(2),
            calls: calls(2, 2, 2),
            journal: &[2, 1],
            snapshot: Some((2, 2)),
        },
    ])
    .await;
}

/// Three nodes, each with locks of its own, load the same empty ledger and stand before their writes: two with X, one
/// with Y. They write one after another: the first write wins, X on the node that comes second is the duplicate of the
/// event X has, without a retry, and Y retries once on the state with X, or the other way round. Over every journal.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_nodes_that_loaded_one_state_apply_one_command_id_once_and_retry_only_the_other_command_in_every_journal() {
    async fn three_nodes<R: EventRepository + Clone + 'static>(repository: &R, journal: &str) {
        let (x, y) = (command(1), command(2));
        // The order in which the nodes write: their commands, the answer and the calls each ends with, and the journal.
        type Order = (&'static str, [(CommandId, Answer, Counted); 3], [CommandId; 2]);
        let orders: [Order; 2] = [
            (
                "X, X, Y",
                [
                    (x, accepted(1), calls(1, 0, 1)),
                    (x, duplicate(1), calls(1, 1, 1)),
                    (y, accepted(2), calls(2, 1, 2)),
                ],
                [x, y],
            ),
            (
                "Y, X, X",
                [
                    (y, accepted(1), calls(1, 0, 1)),
                    (x, accepted(2), calls(2, 1, 2)),
                    (x, duplicate(2), calls(1, 1, 1)),
                ],
                [y, x],
            ),
        ];
        for (index, (order, nodes, written)) in orders.into_iter().enumerate() {
            let id = format!("three-{index}");
            let pause = Pause::Commit(1);
            let held: Vec<Held<R, Ledger>> = (0..3).map(|_| Held::new(repository, 2, 3, (), &[pause])).collect();
            let mut calls = Vec::new();
            for (node, (command_id, _, _)) in held.iter().zip(&nodes) {
                calls.push(node.start(&id, *command_id, 1));
                node.reached(pause).await;
            }
            for ((node, call), (_, expected, counted)) in held.iter().zip(calls).zip(nodes) {
                node.release(pause);
                assert_eq!(answer(finished(call).await), expected, "{journal}, {order}");
                assert_eq!(node.calls(), counted, "{journal}, {order}: loads, lookups, commits");
            }
            let events = assert_invariants(repository, std::slice::from_ref(&id)).await.remove(0);
            let commands: Vec<CommandId> = events.iter().map(|event| event.command_id).collect();
            assert_eq!(commands, written, "{journal}, {order}");
        }
    }
    three_nodes(&MemoryEventRepository::default(), "memory").await;
    let (plain, with_outbox) = (Database::new().await, Database::new().await);
    three_nodes(&PostgresEventRepository::new(plain.pool.clone()), "postgres").await;
    three_nodes(
        &PostgresEventRepositoryWithOutbox::new(with_outbox.pool.clone()),
        "postgres with an outbox",
    )
    .await;
    plain.close().await;
    with_outbox.close().await;
}

/// The lookup of an attempt that wrote nothing fails on PostgreSQL (the node's pool is gone): after a rejection and after a
/// write refused by another node's Y, the command is unavailable, its lookup is made once and nothing is tried again;
/// the journal holds only what the other node wrote. Over both PostgreSQL repositories.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lookup_that_fails_on_postgres_is_unavailable_and_tries_nothing_again_in_both_postgres_repositories() {
    async fn failing_lookups<R: EventRepository + Clone + 'static>(
        db: &Database,
        journal: &str,
        repository: impl Fn(PgPool) -> R,
    ) {
        let free = repository(db.pool.clone());
        let others = node::<R, Ledger>(&free, 2);
        let (x, y) = (command(1), command(2));
        // The value of X (-1 is refused on an empty ledger), the pauses, whether Y is written before X's write, and the
        // calls of the node.
        let cases = [
            ("a rejection", -1, vec![Pause::Lookup(1)], false, calls(1, 1, 0)),
            (
                "a refused write",
                1,
                vec![Pause::Commit(1), Pause::Lookup(1)],
                true,
                calls(1, 1, 1),
            ),
        ];
        for (index, (case, value, pauses, rival, counted)) in cases.into_iter().enumerate() {
            let id = format!("{journal}-{index}");
            let pool = pool_with(
                db,
                PgPoolOptions::new().max_connections(2),
                StatementTimeout::Custom(Duration::from_secs(30)),
            )
            .await;
            let held = Held::<R, Ledger>::new(&repository(pool.clone()), 2, 3, (), &pauses);
            let call = held.start(&id, x, value);
            if rival {
                held.reached(Pause::Commit(1)).await;
                others.execute(&id, y, 1).await.unwrap();
                held.release(Pause::Commit(1));
            }
            held.reached(Pause::Lookup(1)).await;
            pool.close().await;
            held.release(Pause::Lookup(1));
            assert_eq!(answer(finished(call).await), Answer::Unavailable, "{journal}, {case}");
            assert_eq!(held.calls(), counted, "{journal}, {case}: loads, lookups, commits");
            let events = free.events::<Ledger>(&id).await.unwrap();
            let commands: Vec<CommandId> = events.iter().map(|event| event.command_id).collect();
            let expected: Vec<CommandId> = if rival { vec![y] } else { Vec::new() };
            assert_eq!(commands, expected, "{journal}, {case}: only what the other node wrote");
        }
    }
    let db = Database::new().await;
    failing_lookups(&db, "postgres", PostgresEventRepository::new).await;
    failing_lookups(&db, "postgres-with-an-outbox", PostgresEventRepositoryWithOutbox::new).await;
    db.close().await;
}

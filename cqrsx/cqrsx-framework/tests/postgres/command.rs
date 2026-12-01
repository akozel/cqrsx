use super::*;
use cqrsx_core::command::{
    CommandError, CommandExecutor,
    causation::Causation,
    metadata::CommandMetadata,
    observer::{CommandObserver, CommandReport, Outcome},
    planner::{Decision, TaskPlanError, TaskPlanner},
    retry::AggregateConflictRetryPolicy,
};
use cqrsx_core::domain::command::CommandId;
use cqrsx_core::journal::store::EventSourcedStore;
use cqrsx_core::journal::{AggregateStore, EventStamp};
use thiserror::Error;

#[derive(Clone, Default, Serialize, Deserialize)]
struct CommandAggregate {
    values: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
enum CommandEvent {
    Recorded { values: Vec<String> },
}

impl Events for CommandEvent {
    fn event_type(&self) -> &'static str {
        "recorded"
    }

    fn event_version(&self) -> &'static str {
        "1"
    }
}

#[derive(Clone)]
enum Command {
    Record { value: String, expected_count: usize },
    Reject,
}

#[derive(Debug, Error, PartialEq, Eq)]
#[error("rejected")]
struct Rejected;

impl Aggregate for CommandAggregate {
    const TYPE: &'static str = "command_factory_test";
    type Id = String;
    type Command = Command;
    type Event = CommandEvent;
    type Rejection = Rejected;
    type Rules = ();

    fn apply(&mut self, event: CommandEvent) {
        let CommandEvent::Recorded { values } = event;
        self.values = values;
    }
}

impl Decide<CommandAggregate> for Command {
    fn decide(self, aggregate: &CommandAggregate, _: &()) -> Result<CommandEvent, Rejected> {
        match self {
            Command::Record { value, expected_count } if aggregate.values.len() == expected_count => {
                let mut values = aggregate.values.clone();
                values.push(value);
                Ok(CommandEvent::Recorded { values })
            }
            _ => Err(Rejected),
        }
    }
}

fn record(value: &str, expected_count: usize) -> Command {
    Command::Record {
        value: value.to_owned(),
        expected_count,
    }
}

/// One task per decision: the value the command recorded.
struct LastValue;

impl TaskPlanner<CommandAggregate> for LastValue {
    fn plan(&self, decision: &Decision<'_, CommandAggregate>) -> Result<Vec<NewTask>, TaskPlanError> {
        let Some(value) = decision.state.values.last() else {
            return Ok(Vec::new());
        };
        Ok(vec![NewTask::try_new(DummyTaskV1 { value: value.clone() })?])
    }
}

fn planned_executor(pool: &PgPool, interval: usize) -> PostgresExecutor<CommandAggregate> {
    executor::<CommandAggregate>(pool, interval, ()).with_task_planner(LastValue)
}

/// The causation of a command that starts a chain.
fn root(command_id: CommandId) -> Causation {
    Causation {
        command_id,
        correlation_id: command_id,
    }
}

/// The id the core derives for the first task of `causation`'s command on `aggregate_id`.
fn derived_id(causation: &Causation, aggregate_id: &str) -> Uuid {
    causation.task_id(CommandAggregate::TYPE, aggregate_id, &format(), 0)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_conflicting_command_reloads_the_winner_before_deciding_and_publishes_only_its_tasks() {
    let db = Database::new().await;
    // Both commands must reach the database at once, so each goes through an executor of its own, like
    // two nodes: through one executor the second would wait for the first's lock.
    let nodes = [(); 2].map(|_| Arc::new(planned_executor(&db.pool, 1)));
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE events IN SHARE MODE")
        .execute(&mut *gate)
        .await
        .unwrap();
    let mut calls = tokio::task::JoinSet::new();
    let mut causations = HashMap::new();
    for (value, executor) in ["left", "right"].into_iter().zip(nodes.clone()) {
        let command_id = CommandId::generate();
        causations.insert(value, root(command_id));
        calls.spawn(async move {
            let result = executor.execute(&"contended".into(), command_id, record(value, 0)).await;
            (value, result)
        });
    }
    wait_for_blocked_queries(&db.pool, "written_events", 2).await;
    gate.commit().await.unwrap();
    let mut winner = None;
    let mut rejected = 0;
    while let Some(result) = calls.join_next().await {
        let (value, result) = result.unwrap();
        match result {
            Ok(report) => {
                assert_eq!(report.tasks.len(), 1);
                assert!(winner.replace(value).is_none());
            }
            Err(CommandError::Rejected(Rejected)) => rejected += 1,
            other => panic!("unexpected command result: {other:?}"),
        }
    }
    assert_eq!(rejected, 1, "the retry must decide against the committed aggregate state");
    let winner = winner.unwrap();
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let events = repository.events::<CommandAggregate>("contended").await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(parse_json(&events[0].payload), json!({"Recorded": {"values": [winner]}}));
    let snapshot = repository.snapshot::<CommandAggregate>("contended").await.unwrap().unwrap();
    assert_eq!(snapshot.last_sequence, 1);
    assert_eq!(parse_json(&snapshot.payload), json!({"values": [winner]}));
    let published: Vec<Uuid> = sqlx::query_scalar("SELECT id FROM transactional_outbox")
        .fetch_all(&db.pool)
        .await
        .unwrap();
    let winning_id = derived_id(&causations[winner], "contended");
    assert_eq!(
        published,
        vec![winning_id],
        "the loser's re-planned attempt was rejected and published nothing"
    );
    assert_eq!(
        row(&db.pool, winning_id).await.get::<Value, _>("payload"),
        json!({ "value": winner })
    );
    db.close().await;
}

#[tokio::test]
async fn planned_work_publishes_atomically_and_rejections_write_nothing() {
    let db = Database::new().await;
    let executor = planned_executor(&db.pool, 1);
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let command_id = CommandId::generate();
    let causation = root(command_id);
    let report = executor
        .execute(&"accepted".into(), command_id, record("first", 0))
        .await
        .unwrap();
    assert_eq!(report.events.iter().map(|event| event.sequence).collect::<Vec<_>>(), [1]);
    assert_eq!(
        report.tasks.iter().map(NewTask::id).collect::<Vec<_>>(),
        [derived_id(&causation, "accepted")]
    );
    let events = repository.events::<CommandAggregate>("accepted").await.unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(parse_json(&events[0].payload), json!({"Recorded": {"values": ["first"]}}));
    assert!(repository.snapshot::<CommandAggregate>("accepted").await.unwrap().is_some());
    let saved = row(&db.pool, derived_id(&causation, "accepted")).await;
    assert_eq!(saved.get::<String, _>("aggregate_id"), "accepted");
    assert_eq!(saved.get::<String, _>("aggregate_type"), CommandAggregate::TYPE);
    assert_eq!(saved.get::<i64, _>("aggregate_sequence"), 1);
    assert_eq!(saved.get::<Value, _>("payload"), json!({ "value": "first" }));
    assert_eq!(
        saved.get::<Value, _>("metadata"),
        json!({
            "command_id": causation.command_id.to_string(),
            "correlation_id": causation.correlation_id.to_string(),
        }),
        "the core stamps the command and the chain on every planned task"
    );

    assert_eq!(
        executor
            .execute(&"rejected".into(), CommandId::generate(), Command::Reject)
            .await,
        Err(CommandError::Rejected(Rejected))
    );
    assert!(repository.events::<CommandAggregate>("rejected").await.unwrap().is_empty());
    assert!(repository.snapshot::<CommandAggregate>("rejected").await.unwrap().is_none());
    executor
        .execute(&"accepted".into(), CommandId::generate(), record("second", 1))
        .await
        .unwrap();
    let rows: Vec<(String, i64, Value)> =
        sqlx::query_as("SELECT aggregate_id, aggregate_sequence, payload FROM transactional_outbox ORDER BY aggregate_sequence")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    assert_eq!(
        rows,
        [
            ("accepted".to_owned(), 1, json!({ "value": "first" })),
            ("accepted".to_owned(), 2, json!({ "value": "second" })),
        ],
        "one task per committed decision, none of the rejected one"
    );
    db.close().await;
}

/// What a report says: the aggregate id, the command id, the metadata and the ids and bodies of the tasks, or what became
/// of the command.
type Heard = (String, CommandId, CommandMetadata, Result<Vec<(Uuid, Value)>, String>);

/// Notes every report.
#[derive(Default)]
struct Reports(std::sync::Mutex<Vec<Heard>>);

impl CommandObserver<CommandAggregate> for Reports {
    fn observe(&self, report: &CommandReport<'_, CommandAggregate>) {
        let outcome = match report.outcome {
            Outcome::Accepted { tasks } => Ok(tasks.iter().map(|task| (task.id(), task.payload().clone())).collect()),
            Outcome::Rejected(error) => Err(format!("rejected: {error}")),
            Outcome::Conflict => Err("conflict".to_owned()),
            Outcome::Duplicate { sequence } => Err(format!("duplicate of event {sequence}")),
            Outcome::Unavailable => Err("unavailable".to_owned()),
        };
        self.0.lock().unwrap().push((
            report.aggregate_id.clone(),
            report.command_id,
            report.metadata.clone(),
            outcome,
        ));
    }
}

#[tokio::test]
async fn the_observer_reports_the_command_id_the_metadata_and_the_tasks_the_commit_stored() {
    let db = Database::new().await;
    let reports = Arc::new(Reports::default());
    let executor = planned_executor(&db.pool, 1).with_observer(reports.clone());
    let (accepted_id, rejected_id) = (CommandId::generate(), CommandId::generate());
    let metadata = CommandMetadata::default().with_entries([("tenant", "acme")]);
    executor
        .execute_with_metadata(&"observed".into(), accepted_id, record("first", 0), metadata.clone())
        .await
        .unwrap();
    assert_eq!(
        executor.execute(&"observed".into(), rejected_id, Command::Reject).await,
        Err(CommandError::Rejected(Rejected))
    );
    let events = PostgresEventRepositoryWithOutbox::new(db.pool.clone())
        .events::<CommandAggregate>("observed")
        .await
        .unwrap();
    let outbox: Vec<(Uuid, Value)> =
        sqlx::query_as("SELECT id, payload FROM transactional_outbox WHERE aggregate_id = 'observed'")
            .fetch_all(&db.pool)
            .await
            .unwrap();
    let reports = std::mem::take(&mut *reports.0.lock().unwrap());
    let [(id, command_id, reported, accepted), rejected] = &reports[..] else {
        panic!("one report per command: {reports:?}");
    };
    assert_eq!((id.as_str(), *command_id), ("observed", accepted_id));
    assert_eq!(reported, &metadata);
    assert_eq!(
        json!(reported.entries()),
        parse_json(&events[0].metadata),
        "the entries are the event's metadata"
    );
    assert_eq!(events[0].command_id, accepted_id);
    assert_eq!(accepted, &Ok(outbox), "the report's tasks are the outbox rows of the commit");
    assert_eq!(
        rejected,
        &(
            "observed".to_owned(),
            rejected_id,
            CommandMetadata::default(),
            Err("rejected: rejected".to_owned())
        )
    );
    db.close().await;
}

#[tokio::test]
async fn command_metadata_is_stored_with_the_event_and_defaults_to_an_empty_object() {
    let db = Database::new().await;
    let executor = executor::<CommandAggregate>(&db.pool, 1, ());
    // Keys that look like the framework's own are the application's data.
    let metadata = CommandMetadata::default().with_entries([("command_id", "cmd-1"), ("source", "integration")]);
    let first = CommandId::generate();
    CommandExecutor::execute_with_metadata(&executor, &"metadata".into(), first, record("first", 0), metadata.clone())
        .await
        .unwrap();
    let second = CommandId::generate();
    executor
        .execute(&"metadata".into(), second, record("second", 1))
        .await
        .unwrap();
    assert_eq!(
        executor
            .execute_with_metadata(&"metadata".into(), CommandId::generate(), Command::Reject, metadata.clone())
            .await,
        Err(CommandError::Rejected(Rejected))
    );
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let events = repository.events::<CommandAggregate>("metadata").await.unwrap();
    assert_eq!(events.len(), 2, "a rejected command commits neither event nor metadata");
    assert_eq!(
        parse_json(&events[0].metadata),
        json!({"command_id": "cmd-1", "source": "integration"})
    );
    assert_eq!(parse_json(&events[1].metadata), json!({}));
    assert_eq!(
        events
            .iter()
            .map(|event| (event.command_id, event.correlation_id))
            .collect::<Vec<_>>(),
        [(first, first), (second, second)],
        "each event stores the id of its command, which starts its own chain"
    );
    db.close().await;
}

#[tokio::test]
async fn parallel_commands_publish_the_tasks_of_their_own_decisions() {
    let db = Database::new().await;
    let executor = Arc::new(planned_executor(&db.pool, 25));
    let mut commands = tokio::task::JoinSet::new();
    for index in 0..16 {
        let executor = executor.clone();
        commands.spawn(async move {
            let id = format!("parallel-{index}");
            let command_id = CommandId::generate();
            let report = executor.execute(&id, command_id, record(&id, 0)).await.unwrap();
            (id, root(command_id), report)
        });
    }
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    while let Some(result) = commands.join_next().await {
        let (id, causation, report) = result.unwrap();
        assert_eq!(report.tasks[0].id(), derived_id(&causation, &id));
        let saved = row(&db.pool, derived_id(&causation, &id)).await;
        assert_eq!(saved.get::<String, _>("aggregate_id"), id);
        assert_eq!(saved.get::<String, _>("aggregate_type"), CommandAggregate::TYPE);
        assert_eq!(saved.get::<i64, _>("aggregate_sequence"), 1);
        assert_eq!(saved.get::<Value, _>("payload"), json!({ "value": id }));
        let events = repository.events::<CommandAggregate>(&id).await.unwrap();
        assert_eq!(events.len(), 1);
        assert_eq!(parse_json(&events[0].payload), json!({"Recorded": {"values": [id]}}));
    }
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM transactional_outbox")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(count, 16);
    db.close().await;
}

#[tokio::test]
async fn configured_snapshot_interval_replays_snapshot_and_later_events() {
    let db = Database::new().await;
    let executor = executor::<CommandAggregate>(&db.pool, 2, ());
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    executor
        .execute(&"snapshot".into(), CommandId::generate(), record("first", 0))
        .await
        .unwrap();
    assert!(repository.snapshot::<CommandAggregate>("snapshot").await.unwrap().is_none());
    executor
        .execute(&"snapshot".into(), CommandId::generate(), record("second", 1))
        .await
        .unwrap();
    let snapshot = repository.snapshot::<CommandAggregate>("snapshot").await.unwrap().unwrap();
    assert_eq!(snapshot.last_sequence, 2);
    assert_eq!(parse_json(&snapshot.payload), json!({"values": ["first", "second"]}));
    // The third and fourth calls require state from the snapshot, then its tail.
    executor
        .execute(&"snapshot".into(), CommandId::generate(), record("third", 2))
        .await
        .unwrap();
    let store = EventSourcedStore::<_, CommandAggregate>::new(repository).with_snapshots(std::num::NonZeroUsize::new(2).unwrap());
    let context = store.load_aggregate("snapshot").await.unwrap();
    assert_eq!(context.last_sequence, 3);
    assert_eq!(context.aggregate.values, vec!["first", "second", "third"]);
    executor
        .execute(&"snapshot".into(), CommandId::generate(), record("fourth", 3))
        .await
        .unwrap();
    let snapshot = PostgresEventRepositoryWithOutbox::new(db.pool.clone())
        .snapshot::<CommandAggregate>("snapshot")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot.last_sequence, 4);
    assert_eq!(
        parse_json(&snapshot.payload),
        json!({"values": ["first", "second", "third", "fourth"]})
    );
    db.close().await;
}

#[tokio::test]
async fn the_constructor_needs_no_connection_and_closed_pool_errors_remain_unavailable() {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://localhost/unused")
        .unwrap();
    let executor = executor::<CommandAggregate>(&pool, 1, ());
    assert_eq!(pool.size(), 0);
    pool.close().await;
    assert_eq!(
        executor
            .execute(&"unused".into(), CommandId::generate(), record("value", 0))
            .await,
        Err(CommandError::Unavailable)
    );
}

/// The cap lives in the rules: a value is accepted only while the stream is shorter.
#[derive(Clone)]
struct Cap(usize);

#[derive(Clone, Default, Serialize, Deserialize)]
struct CappedAggregate {
    values: Vec<String>,
}

impl Aggregate for CappedAggregate {
    const TYPE: &'static str = "capped_command_test";
    type Id = String;
    type Command = String;
    type Event = CommandEvent;
    type Rejection = Rejected;
    type Rules = Cap;

    fn apply(&mut self, event: CommandEvent) {
        let CommandEvent::Recorded { values } = event;
        self.values = values;
    }
}

impl Decide<CappedAggregate> for String {
    fn decide(self, aggregate: &CappedAggregate, cap: &Cap) -> Result<CommandEvent, Rejected> {
        if aggregate.values.len() >= cap.0 {
            return Err(Rejected);
        }
        let mut values = aggregate.values.clone();
        values.push(self);
        Ok(CommandEvent::Recorded { values })
    }
}

#[tokio::test]
async fn rules_decide_and_the_metadata_is_stored_with_every_event() {
    let db = Database::new().await;
    let executor = executor::<CappedAggregate>(&db.pool, 10, Cap(2));
    let metadata = CommandMetadata::default().with_entries([("source", "test")]);
    for value in ["first", "second"] {
        executor
            .execute_with_metadata(&"capped".into(), CommandId::generate(), value.into(), metadata.clone())
            .await
            .unwrap();
    }
    assert_eq!(
        CommandExecutor::execute(&executor, &"capped".into(), CommandId::generate(), "third".into()).await,
        Err(CommandError::Rejected(Rejected)),
        "the cap from the rules rejects the third value"
    );
    CommandExecutor::execute(&executor, &"other".into(), CommandId::generate(), "first".into())
        .await
        .unwrap();
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let capped = repository.events::<CappedAggregate>("capped").await.unwrap();
    assert_eq!(
        capped
            .iter()
            .map(|event| parse_json(&event.metadata)["source"].clone())
            .collect::<Vec<_>>(),
        [json!("test"), json!("test")]
    );
    let other = repository.events::<CappedAggregate>("other").await.unwrap();
    assert_eq!(parse_json(&other[0].metadata), json!({}));
    db.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aggregate_locks_accept_forty_parallel_commands_without_conflicts() {
    let db = Database::new().await;
    let single_attempt = AggregateConflictRetryPolicy::try_new(1, Duration::ZERO, Duration::ZERO, 0.0).unwrap();
    let executor = Arc::new(executor_with::<CappedAggregate>(&db.pool, 10, single_attempt, Cap(40)));
    let mut commands = tokio::task::JoinSet::new();
    for index in 0..40 {
        let executor = executor.clone();
        commands.spawn(async move {
            executor
                .execute(&"hot".into(), CommandId::generate(), format!("v{index}"))
                .await
        });
    }
    while let Some(result) = commands.join_next().await {
        assert!(result.unwrap().is_ok(), "without a conflict there is nothing to retry");
    }
    let events = PostgresEventRepositoryWithOutbox::new(db.pool.clone())
        .events::<CappedAggregate>("hot")
        .await
        .unwrap();
    assert_eq!(
        events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
        (1..=40).collect::<Vec<_>>()
    );
    db.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_executors_with_their_own_locks_meet_only_in_the_database() {
    let db = Database::new().await;
    // Like two nodes: each executor has its own locks, the optimistic check decides between them.
    let nodes: Vec<_> = (0..2)
        .map(|_| Arc::new(executor::<CappedAggregate>(&db.pool, 10, Cap(40))))
        .collect();
    let mut commands = tokio::task::JoinSet::new();
    for index in 0..40 {
        let node = nodes[index % 2].clone();
        commands.spawn(async move {
            node.execute(&"shared".into(), CommandId::generate(), format!("v{index}"))
                .await
        });
    }
    let mut accepted = 0;
    while let Some(result) = commands.join_next().await {
        match result.unwrap() {
            Ok(_) => accepted += 1,
            Err(CommandError::Conflict) => {}
            other => panic!("unexpected result {other:?}"),
        }
    }
    let events = PostgresEventRepositoryWithOutbox::new(db.pool.clone())
        .events::<CappedAggregate>("shared")
        .await
        .unwrap();
    assert_eq!(events.len(), accepted);
    assert_eq!(
        events.iter().map(|e| e.sequence).collect::<Vec<_>>(),
        (1..=accepted).collect::<Vec<_>>()
    );
    let Some(last) = events.last() else {
        panic!("at least one command wins")
    };
    let last_payload = parse_json(&last.payload);
    let values = last_payload["Recorded"]["values"].as_array().unwrap();
    let unique: std::collections::BTreeSet<_> = values.iter().map(|value| value.as_str().unwrap()).collect();
    assert_eq!(
        (values.len(), unique.len()),
        (accepted, accepted),
        "every accepted value once"
    );
    db.close().await;
}

/// An aggregate whose rules cannot be cloned: the executor owns them, it never clones them per command.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Counted(Vec<String>);

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Counted1(String);

impl Events for Counted1 {
    fn event_type(&self) -> &'static str {
        "counted"
    }

    fn event_version(&self) -> &'static str {
        "1"
    }
}

/// Counts the commands it decided; deliberately not `Clone`.
struct Counter(Arc<AtomicUsize>);

impl Aggregate for Counted {
    const TYPE: &'static str = "core_command_test";
    type Id = String;
    type Command = String;
    type Event = Counted1;
    type Rejection = std::convert::Infallible;
    type Rules = Counter;

    fn apply(&mut self, event: Counted1) {
        self.0.push(event.0);
    }
}

impl Decide<Counted> for String {
    fn decide(self, _: &Counted, counter: &Counter) -> Result<Counted1, std::convert::Infallible> {
        counter.0.fetch_add(1, Ordering::SeqCst);
        Ok(Counted1(self))
    }
}

/// One task per counted value.
struct CountedTasks;

impl TaskPlanner<Counted> for CountedTasks {
    fn plan(&self, decision: &Decision<'_, Counted>) -> Result<Vec<NewTask>, TaskPlanError> {
        let Counted1(value) = decision.event;
        Ok(vec![NewTask::try_new(DummyTaskV1 { value: value.clone() })?])
    }
}

#[tokio::test]
async fn rules_that_are_not_clone_serve_the_executor_which_commits_event_snapshot_and_task_at_once() {
    let db = Database::new().await;
    let decided = Arc::new(AtomicUsize::new(0));
    let executor = executor::<Counted>(&db.pool, 1, Counter(decided.clone())).with_task_planner(CountedTasks);
    let command_id = CommandId::generate();
    let causation = root(command_id);
    let report = executor.execute(&"core".into(), command_id, "accepted".into()).await.unwrap();
    assert_eq!(decided.load(Ordering::SeqCst), 1);
    let repository = PostgresEventRepositoryWithOutbox::new(db.pool.clone());
    let events = repository.events::<Counted>("core").await.unwrap();
    assert_eq!(events.iter().map(|event| event.sequence).collect::<Vec<_>>(), [1]);
    let snapshot = repository.snapshot::<Counted>("core").await.unwrap().unwrap();
    assert_eq!(
        (parse_json(&snapshot.payload), snapshot.last_sequence),
        (json!(["accepted"]), 1)
    );
    let id = causation.task_id(Counted::TYPE, "core", &format(), 0);
    assert_eq!(report.tasks[0].id(), id);
    let saved = row(&db.pool, id).await;
    assert_eq!(saved.get::<String, _>("aggregate_id"), "core");
    assert_eq!(saved.get::<i64, _>("aggregate_sequence"), 1);
    db.close().await;
}

mod contracts {
    use crate::support::ledger::{Delta, Ledger, Rejected, event_for};
    struct CommitBoundary {
        inner: EventSourcedStore<PostgresEventRepository, Ledger>,
        pool: PgPool,
        mode: u8,
        loads: Arc<AtomicUsize>,
        commits: Arc<AtomicUsize>,
        durable: Arc<tokio::sync::Notify>,
    }
    impl AggregateStore<Ledger> for CommitBoundary {
        type Context = cqrsx_core::journal::store::CommittedAggregate<Ledger>;
        async fn load_events(&self, id: &str) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx_core::journal::PersistenceError> {
            self.inner.load_events(id).await
        }
        async fn load_aggregate(&self, id: &str) -> Result<Self::Context, cqrsx_core::journal::PersistenceError> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.inner.load_aggregate(id).await
        }
        async fn sequence_of_command(
            &self,
            id: &str,
            command_id: CommandId,
        ) -> Result<Option<usize>, cqrsx_core::journal::PersistenceError> {
            self.inner.sequence_of_command(id, command_id).await
        }
        async fn commit(
            &self,
            events: Vec<Delta>,
            context: Self::Context,
            stamp: EventStamp,
            tasks: &[NewTask],
        ) -> Result<Vec<EventEnvelope<Ledger>>, cqrsx_core::journal::PersistenceError> {
            let attempt = self.commits.fetch_add(1, Ordering::SeqCst);
            if self.mode == 0 && attempt == 0 {
                PostgresEventRepository::new(self.pool.clone())
                    .persist::<Ledger>(&[event_for(&context.aggregate_id, context.last_sequence + 1, -7)], None)
                    .await
                    .unwrap();
            }
            let result = self.inner.commit(events, context, stamp, tasks).await?;
            if self.mode == 1 {
                return Err(cqrsx_core::journal::PersistenceError::Connection(
                    "response lost after real commit".into(),
                ));
            }
            if self.mode == 2 {
                self.durable.notify_one();
                std::future::pending::<()>().await;
            }
            Ok(result)
        }
    }

    use super::*;
    /// E4: a unique index that is none of the journal's own, broken by a write, is a conflict as any other: the write
    /// leaves nothing behind (no event, no snapshot, no task) and the command answers `Conflict` once its attempts are
    /// used up, with or without a snapshot in the write.
    #[tokio::test]
    async fn an_unrelated_unique_index_on_events_conflicts_the_command_after_its_attempts() {
        use cqrsx_core::command::{CommandError, executor::StoreCommandExecutor, retry::AggregateConflictRetryPolicy};
        let retry = || AggregateConflictRetryPolicy::try_new(3, Duration::ZERO, Duration::ZERO, 0.0).unwrap();
        let db = Database::new().await;
        sqlx::query("CREATE UNIQUE INDEX unrelated_unique ON events (event_type)")
            .execute(&db.pool)
            .await
            .unwrap();
        let repo = PostgresEventRepository::new(db.pool.clone());
        repo.persist::<Ledger>(&[event_for("a", 1, 1)], None).await.unwrap();
        let before = database_state(&db.pool).await;
        assert!(matches!(
            repo.persist::<Ledger>(&[event_for("b", 1, 2)], None).await,
            Err(PersistenceError::Conflict)
        ));
        assert_eq!(database_state(&db.pool).await, before);

        // The plain repository: every attempt loads, commits and conflicts.
        let loads = Arc::new(AtomicUsize::new(0));
        let commits = Arc::new(AtomicUsize::new(0));
        let executor = StoreCommandExecutor::new(
            CommitBoundary {
                inner: EventSourcedStore::new(PostgresEventRepository::new(db.pool.clone())),
                pool: db.pool.clone(),
                mode: 3,
                loads: loads.clone(),
                commits: commits.clone(),
                durable: Arc::default(),
            },
            (),
            retry(),
            cqrsx_core::command::locks::LockLimits::default(),
        );
        assert!(matches!(
            executor.execute(&"command".into(), CommandId::generate(), 2).await,
            Err(CommandError::Conflict)
        ));
        assert_eq!(loads.load(Ordering::SeqCst), 3);
        assert_eq!(commits.load(Ordering::SeqCst), 3);
        assert_eq!(database_state(&db.pool).await, before);

        // The outbox repository, the write of the framework: without a snapshot (the event is skipped and counted), then
        // with one in every write (the statement fails and the snapshot goes back with the event).
        for snapshot_every in [1_000, 1] {
            let executor = executor_with::<Ledger>(&db.pool, snapshot_every, retry(), ());
            assert!(
                matches!(
                    executor.execute(&"command".into(), CommandId::generate(), 2).await,
                    Err(CommandError::Conflict)
                ),
                "a snapshot every {snapshot_every}"
            );
            assert_eq!(database_state(&db.pool).await, before, "a snapshot every {snapshot_every}");
        }
        db.close().await;
    }

    #[tokio::test]
    async fn command_retry_rechecks_balance_and_unknown_or_cancelled_response_keeps_durable_commit() {
        use cqrsx_core::command::{CommandError, executor::StoreCommandExecutor, retry::AggregateConflictRetryPolicy};
        let db = Database::new().await;
        for mode in 0..3 {
            let id = format!("boundary-{mode}");
            let repo = PostgresEventRepository::new(db.pool.clone());
            if mode == 0 {
                repo.persist::<Ledger>(&[event_for(&id, 1, 10)], None).await.unwrap();
            }
            let pool = db.pool.clone();
            let loads = Arc::new(AtomicUsize::new(0));
            let commits = Arc::new(AtomicUsize::new(0));
            let durable = Arc::new(tokio::sync::Notify::new());
            let executor = StoreCommandExecutor::new(
                CommitBoundary {
                    inner: EventSourcedStore::new(PostgresEventRepository::new(pool.clone())),
                    pool: pool.clone(),
                    mode,
                    loads: loads.clone(),
                    commits: commits.clone(),
                    durable: durable.clone(),
                },
                (),
                AggregateConflictRetryPolicy::try_new(3, Duration::ZERO, Duration::ZERO, 0.0).unwrap(),
                cqrsx_core::command::locks::LockLimits::default(),
            );
            if mode == 2 {
                let id = id.clone();
                let task = tokio::spawn(async move { executor.execute(&id, CommandId::generate(), 10).await });
                tokio::time::timeout(Duration::from_secs(10), durable.notified())
                    .await
                    .unwrap();
                task.abort();
                assert!(
                    tokio::time::timeout(Duration::from_secs(10), task)
                        .await
                        .unwrap()
                        .unwrap_err()
                        .is_cancelled()
                );
            } else {
                let result = executor
                    .execute(&id, CommandId::generate(), if mode == 0 { -7 } else { 10 })
                    .await;
                if mode == 0 {
                    assert!(matches!(result, Err(CommandError::Rejected(Rejected))));
                } else {
                    assert!(matches!(result, Err(CommandError::Unavailable)));
                }
            }
            assert_eq!(loads.load(Ordering::SeqCst), if mode == 0 { 2 } else { 1 });
            assert_eq!(commits.load(Ordering::SeqCst), 1);
            let context = EventSourcedStore::<_, Ledger>::new(repo).load_aggregate(&id).await.unwrap();
            assert_eq!(context.aggregate.0, if mode == 0 { vec![10, -7] } else { vec![10] });
            assert_eq!(context.last_sequence, if mode == 0 { 2 } else { 1 });
        }
        db.close().await;
    }
}

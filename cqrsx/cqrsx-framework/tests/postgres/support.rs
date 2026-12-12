use super::*;

/// The schemas a test database needs: the checkpoints only where the stores of the views are built.
fn schemas() -> Vec<&'static str> {
    #[cfg_attr(not(feature = "projections-postgres"), allow(unused_mut))]
    let mut schemas = vec![EVENT_STORE_SCHEMA, TRANSACTIONAL_OUTBOX_SCHEMA];
    #[cfg(feature = "projections-postgres")]
    schemas.push(PROJECTION_CHECKPOINTS_SCHEMA);
    schemas
}

/// JSON text the journal stored, parsed: what a test compares where the order of the keys is not the point (the
/// metadata is a map).
pub(super) fn parse_json(text: &str) -> Value {
    serde_json::from_str(text).expect("the journal stores JSON text")
}

/// The database of one test: a PostgreSQL container with the cqrsx schemas.
pub(super) struct Database {
    /// The pool of the container, made like the one a process shares between the command executors and the task queue.
    pub(super) pool: PgPool,
    container: Postgres,
}

impl Database {
    pub(super) async fn new() -> Self {
        let container = Postgres::start(
            |options| {
                connect_pool(
                    options,
                    ConnectionPingPolicy::Idle(DEFAULT_IDLE_PING_AFTER),
                    StatementTimeout::Custom(Duration::from_secs(30)),
                )
            },
            &schemas(),
        )
        .await;
        Self {
            pool: container.pool.clone(),
            container,
        }
    }

    pub(super) async fn close(self) {
        self.container.close().await;
    }
}

/// A pool on this database whose sessions carry `timeout`, like the one a process shares between the
/// command executors and the task queue.
pub(super) async fn pool_with(db: &Database, pool: PgPoolOptions, timeout: StatementTimeout) -> PgPool {
    connect_pool_with(
        db.pool.connect_options().as_ref().clone(),
        pool,
        ConnectionPingPolicy::Default,
        timeout,
    )
    .await
    .unwrap()
}

pub(super) fn new_task() -> NewTask {
    NewTask::try_new(DummyTaskV1 {
        value: "runtime".to_owned(),
    })
    .unwrap()
}
pub(super) fn format() -> TaskFormat {
    TaskFormat::of::<DummyTaskV1>()
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct DummyTaskV1 {
    pub(super) value: String,
}

impl Task for DummyTaskV1 {
    const TYPE: &'static str = "dummy_task";
    const VERSION: i32 = 1;
}

/// What a command gives the events it commits: ids of its own, the time of the commit, no metadata.
pub(super) fn stamp() -> EventStamp {
    let command_id = CommandId::generate();
    EventStamp {
        command_id,
        correlation_id: command_id,
        recorded_at: Utc::now().trunc_subsecs(6),
        metadata: HashMap::new(),
    }
}

pub(super) fn event(id: &str, sequence: usize) -> SerializedEvent {
    let payload = TestEvent::Recorded {
        value: format!("event-{sequence}"),
    };
    SerializedEvent {
        aggregate_id: id.to_owned(),
        sequence,
        aggregate_type: TestAggregate::TYPE.to_owned(),
        event_type: payload.event_type().to_owned(),
        event_version: 1,
        command_id: CommandId::generate(),
        correlation_id: CommandId::generate(),
        recorded_at: Utc::now().trunc_subsecs(6),
        payload: serde_json::to_string(&payload).unwrap(),
        metadata: json!({"tenant": "acme"}).to_string(),
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(super) struct TestAggregate;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(super) enum TestEvent {
    Recorded { value: String },
}

impl Events for TestEvent {
    fn event_type(&self) -> &'static str {
        "recorded"
    }

    fn event_version(&self) -> i32 {
        1
    }
}

impl Aggregate for TestAggregate {
    const TYPE: &'static str = "runtime_test";
    type Id = String;
    type Command = ();
    type Event = TestEvent;
    type Rejection = std::convert::Infallible;
    type Rules = ();

    fn apply(&mut self, _: Self::Event) {}
}

impl Decide<TestAggregate> for () {
    fn decide(self, _: &TestAggregate, _: &()) -> Result<TestEvent, std::convert::Infallible> {
        Ok(TestEvent::Recorded { value: String::new() })
    }
}

pub(super) fn worker_event(id: &str) -> SerializedEvent {
    event(id, 1)
}

pub(super) async fn enqueue(pool: &PgPool, tasks: Vec<NewTask>) {
    let id = Uuid::new_v4().to_string();
    PostgresEventRepositoryWithOutbox::new(pool.clone())
        .persist_with_tasks::<TestAggregate>(&[worker_event(&id)], None, &tasks)
        .await
        .unwrap();
}

pub(super) struct TestAdapter {
    pub(super) outcome: TaskResult,
}

impl TaskAdapter for TestAdapter {
    fn formats(&self) -> Vec<TaskFormat> {
        vec![format()]
    }

    async fn invoke(&self, _: &TaskContext, _: TaskCommand) -> Result<TaskResult, UnreadableTask> {
        Ok(self.outcome.clone())
    }
}

pub(super) fn adapter(outcome: TaskResult) -> TestAdapter {
    TestAdapter { outcome }
}

pub(super) struct HangingAdapter;

impl TaskAdapter for HangingAdapter {
    fn formats(&self) -> Vec<TaskFormat> {
        vec![format()]
    }

    async fn invoke(&self, _: &TaskContext, _: TaskCommand) -> Result<TaskResult, UnreadableTask> {
        Ok(std::future::pending().await)
    }
}

pub(super) struct CountingAdapter(pub(super) Arc<AtomicUsize>);

impl TaskAdapter for CountingAdapter {
    fn formats(&self) -> Vec<TaskFormat> {
        vec![format()]
    }

    async fn invoke(&self, _: &TaskContext, _: TaskCommand) -> Result<TaskResult, UnreadableTask> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(TaskResult::Done)
    }
}
pub(super) async fn row(pool: &PgPool, id: Uuid) -> sqlx::postgres::PgRow {
    sqlx::query("SELECT * FROM transactional_outbox WHERE id = $1")
        .bind(id)
        .fetch_one(pool)
        .await
        .unwrap()
}
pub(super) async fn make_ready(pool: &PgPool, id: Uuid) {
    sqlx::query("UPDATE transactional_outbox SET available_at = now() - interval '1 second' WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}
pub(super) async fn expire(pool: &PgPool, id: Uuid) {
    sqlx::query("UPDATE transactional_outbox SET lease_until = now() - interval '1 second' WHERE id = $1")
        .bind(id)
        .execute(pool)
        .await
        .unwrap();
}
pub(super) async fn claim(queue: &PostgresTaskQueue) -> Vec<LeasedTask> {
    queue.claim(&format(), "test", 100, Duration::from_secs(60)).await.unwrap()
}

// Observe server-side contention before releasing the test's lock. A barrier
// alone cannot ensure that both SQL statements have reached PostgreSQL.
pub(super) async fn wait_for_blocked_queries(pool: &PgPool, query_fragment: &str, count: i64) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let blocked: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
                 AND pid <> pg_backend_pid() AND state = 'active' AND wait_event_type = 'Lock' \
                 AND strpos(query, $1) > 0",
            )
            .bind(query_fragment)
            .fetch_one(pool)
            .await
            .unwrap();
            if blocked >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("competing SQL statements must reach the held lock");
}

pub(super) async fn assert_worker_state(pool: &PgPool, id: Uuid, status: &str, attempts: i32, error: Option<&str>) {
    let saved = row(pool, id).await;
    assert_eq!(saved.get::<String, _>("status"), status);
    assert_eq!(saved.get::<i32, _>("attempts"), attempts);
    assert_eq!(saved.get::<Option<String>, _>("last_error").as_deref(), error);
    let processing = status == "processing";
    let finished = status == "completed" || status == "failed";
    assert_eq!(saved.get::<Option<String>, _>("owner").is_some(), processing);
    assert_eq!(saved.get::<Option<Uuid>, _>("lease_token").is_some(), processing);
    assert_eq!(saved.get::<Option<DateTime<Utc>>, _>("lease_until").is_some(), processing);
    assert_eq!(saved.get::<Option<DateTime<Utc>>, _>("finished_at").is_some(), finished);
}

/// The cause the row of task `id` stores: none while the task has not failed.
pub(super) async fn stored_cause(pool: &PgPool, id: Uuid) -> Option<String> {
    row(pool, id).await.get::<Option<String>, _>("failure_cause")
}

pub(super) async fn assert_failure_cause(pool: &PgPool, id: Uuid, cause: Option<TaskFailureCause>) {
    assert_eq!(
        stored_cause(pool, id).await.as_deref(),
        cause.map(TaskFailureCause::as_str),
        "the cause of task {id}"
    );
}

pub(super) fn dispatcher<A: TaskAdapter>(adapter: A) -> TaskDispatcher<A> {
    TaskDispatcher::try_new(vec![adapter]).unwrap()
}

#[path = "support/held.rs"]
pub(crate) mod held;
#[path = "support/ledger.rs"]
pub(crate) mod ledger;
#[path = "support/lost_acknowledgements.rs"]
pub(crate) mod lost_acknowledgements;
#[path = "support/repository.rs"]
pub(crate) mod repository;

pub(crate) async fn database_state(pool: &PgPool) -> Value {
    sqlx::query_scalar("SELECT jsonb_build_object('events', (SELECT coalesce(jsonb_agg(to_jsonb(e) ORDER BY aggregate_type, aggregate_id, sequence), '[]') FROM events e), 'snapshots', (SELECT coalesce(jsonb_agg(to_jsonb(s) ORDER BY aggregate_type, aggregate_id, last_sequence), '[]') FROM snapshots s), 'tasks', (SELECT coalesce(jsonb_agg(to_jsonb(t) ORDER BY id), '[]') FROM transactional_outbox t))").fetch_one(pool).await.unwrap()
}

/// The command executor of `A` over the outbox repository on `pool`, snapshots every `snapshot_every` events, the
/// default conflict retry and the default lock limits: what the framework builds for an aggregate type.
pub(super) fn executor<A: cqrsx_core::domain::aggregate::Aggregate + 'static>(
    pool: &PgPool,
    snapshot_every: usize,
    rules: A::Rules,
) -> PostgresExecutor<A> {
    executor_with(
        pool,
        snapshot_every,
        cqrsx_core::command::retry::AggregateConflictRetryPolicy::default(),
        rules,
    )
}

/// Like [`executor`] with the conflict retry `retry`.
pub(super) fn executor_with<A: cqrsx_core::domain::aggregate::Aggregate + 'static>(
    pool: &PgPool,
    snapshot_every: usize,
    retry: cqrsx_core::command::retry::AggregateConflictRetryPolicy,
    rules: A::Rules,
) -> PostgresExecutor<A> {
    let store = cqrsx_core::journal::store::EventSourcedStore::new(
        cqrsx_framework::postgres::outbox::PostgresEventRepositoryWithOutbox::new(pool.clone()),
    )
    .with_snapshots(std::num::NonZeroUsize::new(snapshot_every).unwrap());
    cqrsx_core::command::executor::StoreCommandExecutor::new(
        store,
        rules,
        retry,
        cqrsx_core::command::locks::LockLimits::default(),
    )
}

/// The executor type of [`executor`].
pub(super) type PostgresExecutor<A> = cqrsx_core::command::executor::StoreCommandExecutor<
    A,
    cqrsx_core::journal::store::EventSourcedStore<cqrsx_framework::postgres::outbox::PostgresEventRepositoryWithOutbox, A>,
>;

/// The task runtime over the task queue on `pool`.
pub(super) fn task_runtime<A: cqrsx_core::worker::adapter::TaskAdapter + 'static>(
    pool: &PgPool,
    dispatcher: Arc<TaskDispatcher<A>>,
    config: cqrsx_core::worker::runtime::config::TaskRuntimeConfig,
    policies: cqrsx_core::task::policy::Policies,
) -> cqrsx_core::worker::runtime::TaskRuntime<cqrsx_framework::postgres::task_queue::PostgresTaskQueue, A> {
    cqrsx_core::worker::runtime::prepare(
        Arc::new(cqrsx_framework::postgres::task_queue::PostgresTaskQueue::new(pool.clone())),
        dispatcher,
        config,
        policies,
    )
}

#![cfg(feature = "event-store-postgres")]
// Test code: a panic is the failed check (rule 8 of .claude/rules/rust-style.md); clippy.toml allows it only inside
// `#[test]` functions, not in the helpers of this crate.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::indexing_slicing
)]
use cqrsx_core::worker::queue::storage_config::TaskStorageConfig;

use std::{
    io,
    sync::{Arc, Mutex},
    time::Duration,
};

use cqrsx_core::domain::aggregate::Aggregate;
use cqrsx_core::domain::command::{CommandId, Decide};
use cqrsx_core::domain::event::EventEnvelope;
use cqrsx_core::domain::event::Events;
use cqrsx_core::journal::AggregateContext;
use cqrsx_core::journal::{AggregateStore, EventStamp};
use cqrsx_core::{
    command::{CommandError, executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy},
    journal::store::EventSourcedStore,
    task::{attempt::TaskAttempt, format::TaskFormat},
    worker::{
        TaskResult,
        adapter::TaskAdapter,
        context::{TaskCommand, TaskContext},
        dispatcher::TaskDispatcher,
        executor::default_executor::DefaultTaskExecutor,
        queue::{
            TaskProcessingError, TaskQueue,
            lease::{LeasedTask, TaskLease},
            settlement::{LeaseRecoveryReport, SettlementRequest, SettlementResult, TaskFailure, TaskFailureCause},
        },
        runtime::{self, worker_pool_config::TaskWorkerPoolConfig},
    },
};
use cqrsx_framework::postgres::outbox::PostgresEventRepositoryWithOutbox;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

// One test in a separate executable owns the irreversible process-global logger.
struct RecordingLogger(Mutex<Vec<String>>);
static LOGGER: RecordingLogger = RecordingLogger(Mutex::new(Vec::new()));
impl log::Log for RecordingLogger {
    fn enabled(&self, _: &log::Metadata<'_>) -> bool {
        true
    }
    fn log(&self, record: &log::Record<'_>) {
        self.0.lock().unwrap().push(record.args().to_string());
    }
    fn flush(&self) {}
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct ProbeAggregate;
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct ProbeEvent;
impl Events for ProbeEvent {
    fn event_type(&self) -> &'static str {
        "recorded"
    }
    fn event_version(&self) -> i32 {
        1
    }
}
impl Aggregate for ProbeAggregate {
    const TYPE: &'static str = "log_fallback";
    type Id = String;
    type Command = ();
    type Event = ProbeEvent;
    type Rejection = io::Error;
    type Rules = ();
    fn apply(&mut self, _: ProbeEvent) {}
}
impl Decide<ProbeAggregate> for () {
    fn decide(self, _: &ProbeAggregate, _: &()) -> Result<ProbeEvent, io::Error> {
        Ok(ProbeEvent)
    }
}
struct ProbeContext(ProbeAggregate);
impl AggregateContext<ProbeAggregate> for ProbeContext {
    fn aggregate(&self) -> &ProbeAggregate {
        &self.0
    }
    fn sequence_of_command(&self, _: CommandId) -> Option<usize> {
        None
    }
}
struct UnavailableStore;
impl AggregateStore<ProbeAggregate> for UnavailableStore {
    type Context = ProbeContext;
    async fn load_events(&self, _: &str) -> Result<Vec<EventEnvelope<ProbeAggregate>>, cqrsx_core::journal::PersistenceError> {
        Err(cqrsx_core::journal::PersistenceError::Unexpected(Box::new(io::Error::other(
            "private_source",
        ))))
    }
    async fn load_aggregate(&self, _: &str) -> Result<ProbeContext, cqrsx_core::journal::PersistenceError> {
        Err(cqrsx_core::journal::PersistenceError::Unexpected(Box::new(io::Error::other(
            "private_source",
        ))))
    }
    async fn sequence_of_command(&self, _: &str, _: CommandId) -> Result<Option<usize>, cqrsx_core::journal::PersistenceError> {
        Ok(None)
    }
    async fn commit(
        &self,
        _: Vec<ProbeEvent>,
        _: ProbeContext,
        _: EventStamp,
        _: &[cqrsx_core::task::NewTask],
    ) -> Result<Vec<EventEnvelope<ProbeAggregate>>, cqrsx_core::journal::PersistenceError> {
        Err(cqrsx_core::journal::PersistenceError::Unexpected(Box::new(io::Error::other(
            "private_source",
        ))))
    }
}

fn format() -> TaskFormat {
    TaskFormat::try_new("private_type\nmail@example.com", 1).unwrap()
}
struct FailingAdapter;

impl TaskAdapter for FailingAdapter {
    fn formats(&self) -> Vec<TaskFormat> {
        vec![format()]
    }
    async fn invoke(&self, _: &TaskContext, _: TaskCommand) -> TaskResult {
        TaskResult::fail("private_handler_reason")
    }
}
struct Queue {
    pending: Mutex<Option<LeasedTask>>,
    stop: CancellationToken,
}
impl TaskQueue for Queue {
    async fn claim(&self, _: &TaskFormat, _: &str, _: usize, _: Duration) -> Result<Vec<LeasedTask>, TaskProcessingError> {
        Ok(self.pending.lock().unwrap().take().into_iter().collect())
    }
    async fn settle(&self, task: &LeasedTask, request: SettlementRequest) -> Result<SettlementResult, TaskProcessingError> {
        assert_eq!(
            request,
            SettlementRequest::Failed {
                reason: "private_handler_reason".into()
            }
        );
        self.stop.cancel();
        Ok(SettlementResult::Failed(TaskFailure {
            task_id: task.attempt().task_id(),
            format: task.attempt().format().clone(),
            attempt_number: task.attempt().number(),
            cause: TaskFailureCause::HandlerFailure,
        }))
    }
    async fn recover_expired(&self, _: usize) -> Result<LeaseRecoveryReport, TaskProcessingError> {
        Ok(LeaseRecoveryReport::default())
    }
    async fn without_handler(
        &self,
        _: &[cqrsx_core::task::format::TaskFormat],
        _: std::time::Duration,
    ) -> Result<Vec<cqrsx_core::worker::queue::TasksWithoutHandler>, TaskProcessingError> {
        Ok(Vec::new())
    }
}

#[tokio::test]
async fn diagnostics_fall_back_to_log_without_a_tracing_subscriber_and_redact_private_data() {
    assert!(!tracing::dispatcher::has_been_set());
    log::set_logger(&LOGGER).unwrap();
    log::set_max_level(log::LevelFilter::Trace);
    let pool = sqlx::postgres::PgPoolOptions::new()
        .connect_lazy("postgres://localhost/unused")
        .unwrap();
    pool.close().await;
    let store = EventSourcedStore::new(PostgresEventRepositoryWithOutbox::new(pool))
        .with_snapshots(std::num::NonZeroUsize::new(25).unwrap());
    let executor =
        StoreCommandExecutor::<ProbeAggregate, _>::new(store, (), AggregateConflictRetryPolicy::default(), LockLimits::default());
    assert!(matches!(
        executor.execute(&"private_id".into(), CommandId::generate(), ()).await,
        Err(CommandError::Unavailable)
    ));
    let executor = StoreCommandExecutor::new(
        UnavailableStore,
        (),
        AggregateConflictRetryPolicy::default(),
        LockLimits::default(),
    );
    assert!(matches!(
        executor.execute(&"private_id".into(), CommandId::generate(), ()).await,
        Err(CommandError::Unavailable)
    ));
    let stop = CancellationToken::new();
    let id = Uuid::new_v4();
    let queue = Arc::new(Queue {
        pending: Mutex::new(Some(LeasedTask::new(
            TaskAttempt::try_new(
                id,
                format(),
                json!({"secret": "private_payload"}),
                json!({"secret": "private_metadata"}),
                1,
            )
            .unwrap(),
            TaskLease::new(Uuid::new_v4(), tokio::time::Instant::now() + Duration::from_secs(60)),
        ))),
        stop: stop.clone(),
    });
    let config = TaskWorkerPoolConfig::builder()
        .concurrency(1)
        .buffer_capacity(1)
        .poll_interval(Duration::from_secs(1))
        .handler_timeout(Duration::from_secs(15))
        .lease(Duration::from_secs(60))
        .build()
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        runtime::supervisor::run(
            queue.clone(),
            Arc::new(DefaultTaskExecutor::new(queue, TaskStorageConfig::default())),
            TaskDispatcher::try_new(vec![FailingAdapter]).unwrap(),
            config,
            stop,
        ),
    )
    .await
    .unwrap()
    .unwrap();
    let log = LOGGER.0.lock().unwrap().join("\n");
    assert_eq!(log.matches("command execution failed").count(), 2);
    assert!(log.contains("storage_category=\"pool_closed\""));
    assert!(log.contains("category=\"unexpected\""));
    assert!(log.contains("concurrency=1 buffer_capacity=1 buffer_refill_percent=25 lease_seconds=60"));
    assert!(log.contains("task failed"));
    assert!(log.contains(&id.to_string()));
    assert!(log.contains("task_type=unknown task_version=1 attempt=1 reason=permanent failure"));
    assert!(!log.contains("private_"));
    assert!(!log.contains("mail@example.com"));
    assert!(!tracing::dispatcher::has_been_set());
}

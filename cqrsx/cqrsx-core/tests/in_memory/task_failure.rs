//! A task that fails in the runtime over the queue in memory keeps the cause of its failure: a task its handler cannot
//! read fails on its first attempt, whatever its budget, and the log line names the cause without the payload.
use crate::projection::support::Logged;
use chrono::{SubsecRound, Utc};
use cqrsx_core::{
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
        event::{EventEnvelope, Events},
        rejection::Rejection,
    },
    journal::{repository::EventRepository, serialized_event::SerializedEvent},
    memory::{
        event_repository::MemoryEventRepository,
        task_queue::{MemoryTaskQueue, QueuedTask, TaskStatus},
    },
    task::{NewTask, format::TaskFormat, policy::Policies, task},
    worker::{
        TaskResult,
        handlers::TaskHandlers,
        queue::{settlement::TaskFailureCause, storage_config::TaskStorageConfig},
        runtime::worker_pool_config::TaskWorkerPoolConfig,
        runtime::{config::TaskRuntimeConfig, prepare},
        task_handler,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::HashMap,
    num::NonZeroU16,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
use tokio_util::sync::CancellationToken;

/// An aggregate that only carries the events a task is published with.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct Note;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
struct Written;

impl Events for Written {
    fn event_type(&self) -> &'static str {
        "written"
    }
    fn event_version(&self) -> i32 {
        1
    }
}

#[derive(Debug, thiserror::Error, Rejection)]
#[allow(dead_code)]
enum Never {
    #[error("never")]
    Never,
}

impl Decide<Note> for Written {
    fn decide(self, _: &Note, _: &()) -> Result<Written, Never> {
        Ok(self)
    }
}

impl Aggregate for Note {
    const TYPE: &'static str = "note";
    type Id = String;
    type Command = Written;
    type Event = Written;
    type Rejection = Never;
    type Rules = ();

    fn apply(&mut self, _: Written) {}
}

#[derive(Debug, Serialize, Deserialize)]
#[task(name = "greet", version = 1)]
struct Greet {
    name: String,
}

#[derive(Debug, Serialize, Deserialize)]
#[task(name = "explode", version = 1)]
struct Explode {}

static GREETED: AtomicUsize = AtomicUsize::new(0);

#[task_handler]
async fn greet(_: Greet) -> TaskResult {
    GREETED.fetch_add(1, Ordering::SeqCst);
    TaskResult::Done
}

#[task_handler]
async fn explode(_: Explode) -> TaskResult {
    panic!("private_panic_message")
}

/// `task` published with an event of a note, as the journal publishes the tasks of a command.
async fn publish(journal: &MemoryEventRepository, task: NewTask) {
    let event = SerializedEvent::try_from(&EventEnvelope::<Note> {
        aggregate_id: "n".into(),
        sequence: 1,
        command_id: CommandId::generate(),
        correlation_id: CommandId::generate(),
        recorded_at: Utc::now().trunc_subsecs(6),
        payload: Written,
        metadata: HashMap::new(),
    })
    .unwrap();
    journal.persist_with_tasks::<Note>(&[event], None, &[task]).await.unwrap();
}

/// The runtime over `journal`'s queue until the one task has failed; its row then.
async fn run_until_failed(journal: &MemoryEventRepository) -> QueuedTask {
    let queue = Arc::new(MemoryTaskQueue::new(journal.clone()));
    let dispatcher = TaskHandlers::new().handler(greet).handler(explode).build().unwrap();
    let pool = TaskWorkerPoolConfig::builder()
        .concurrency(1)
        .buffer_capacity(1)
        .poll_interval(Duration::from_millis(5))
        .handler_timeout(Duration::from_secs(30))
        .lease(Duration::from_secs(120))
        .build()
        .unwrap();
    let config = TaskRuntimeConfig::try_new(TaskStorageConfig::default(), pool).unwrap();
    let runtime = prepare(queue.clone(), Arc::new(dispatcher), config, Policies::default());
    let shutdown = CancellationToken::new();
    let running = tokio::spawn(runtime.run(shutdown.clone()));
    let failed = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let [row] = &queue.tasks()[..]
                && row.status == TaskStatus::Failed
            {
                return row.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the task fails");
    shutdown.cancel();
    running.await.unwrap().unwrap();
    failed
}

#[tokio::test]
async fn a_task_its_handler_cannot_read_fails_on_its_first_attempt_whatever_its_budget_and_the_log_names_the_cause() {
    let logged = Logged::capture();
    let journal = MemoryEventRepository::default();
    let unreadable = NewTask::from_payload(
        TaskFormat::of::<Greet>(),
        json!({ "name": { "private_value": "secret@example.com" } }),
    )
    .unwrap()
    .with_max_attempts(NonZeroU16::new(3).unwrap());
    publish(&journal, unreadable).await;
    let failed = run_until_failed(&journal).await;
    assert_eq!(
        (failed.attempts, failed.failure_cause, failed.last_error.as_deref()),
        (
            1,
            Some(TaskFailureCause::UnreadableTask),
            Some("invalid greet v1 task payload")
        )
    );
    assert_eq!(GREETED.load(Ordering::SeqCst), 0, "the handler was not called");
    let lines = logged.lines();
    let line = lines
        .iter()
        .find(|line| line.contains("task failed"))
        .expect("the failure is logged");
    assert!(line.contains("cause=unreadable_task"), "{line}");
    assert!(!line.contains("reason="), "{line}");
    for line in &lines {
        assert!(
            !line.contains("private_value") && !line.contains("secret@example.com"),
            "{line}"
        );
    }
}

#[tokio::test]
async fn a_handler_that_panics_on_the_last_attempt_fails_the_task_with_the_attempt_limit() {
    let journal = MemoryEventRepository::default();
    let task = NewTask::from_payload(TaskFormat::of::<Explode>(), json!({}))
        .unwrap()
        .with_max_attempts(NonZeroU16::new(1).unwrap());
    publish(&journal, task).await;
    let failed = run_until_failed(&journal).await;
    assert_eq!(
        (failed.attempts, failed.failure_cause, failed.last_error.as_deref()),
        (1, Some(TaskFailureCause::AttemptLimitReached), Some("handler panicked"))
    );
}

//! The cause of a failed task on PostgreSQL: the statement that fails a task writes its cause, and the confirmed result
//! reads it back from the row.
use super::*;
use cqrsx_core::worker::{
    TaskHandler, adapter::json::JsonTaskAdapter, queue::lease::LeasedTask, runtime::config::TaskRuntimeConfig,
};
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicUsize, Ordering},
};

fn failed(reason: &str) -> SettlementRequest {
    SettlementRequest::Failed { reason: reason.into() }
}

fn retry() -> SettlementRequest {
    SettlementRequest::Retry {
        delay: Duration::ZERO,
        reason: "busy".into(),
    }
}

/// A queue with one task of `max_attempts` claimed once.
async fn claimed_task(db: &Database, max_attempts: u16) -> (PostgresTaskQueue, NewTask, LeasedTask) {
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let task = new_task().with_max_attempts(NonZeroU16::new(max_attempts).unwrap());
    enqueue(&db.pool, vec![task.clone()]).await;
    let leased = claim(&queue).await.pop().unwrap();
    (queue, task, leased)
}

fn cause_of(result: &SettlementResult) -> Option<TaskFailureCause> {
    result.failure().map(|failure| failure.cause)
}

#[tokio::test]
async fn a_handler_failure_on_the_first_attempt_stores_its_cause_and_confirms_it() {
    let db = Database::new().await;
    let (queue, task, leased) = claimed_task(&db, 3).await;
    assert_failure_cause(&db.pool, task.id(), None).await;
    let result = queue.settle(&leased, failed("invalid address")).await.unwrap();
    assert_eq!(cause_of(&result), Some(TaskFailureCause::HandlerFailure));
    assert_worker_state(&db.pool, task.id(), "failed", 1, Some("invalid address")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::HandlerFailure)).await;
    db.close().await;
}

#[tokio::test]
async fn an_unreadable_task_fails_on_its_first_attempt_whatever_its_budget_and_stores_its_cause() {
    let db = Database::new().await;
    let (queue, task, leased) = claimed_task(&db, 5).await;
    let request = SettlementRequest::Unreadable {
        reason: "invalid dummy_task v1 task payload".into(),
    };
    let result = queue.settle(&leased, request).await.unwrap();
    assert_eq!(cause_of(&result), Some(TaskFailureCause::UnreadableTask));
    assert_worker_state(&db.pool, task.id(), "failed", 1, Some("invalid dummy_task v1 task payload")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::UnreadableTask)).await;
    assert!(claim(&queue).await.is_empty());
    db.close().await;
}

#[tokio::test]
async fn a_retry_fails_the_task_with_the_attempt_limit_only_on_its_last_attempt() {
    let db = Database::new().await;
    let (queue, task, first) = claimed_task(&db, 2).await;
    let result = queue.settle(&first, retry()).await.unwrap();
    assert_eq!(result, SettlementResult::RetryScheduled);
    assert_worker_state(&db.pool, task.id(), "pending", 1, Some("busy")).await;
    assert_failure_cause(&db.pool, task.id(), None).await;
    make_ready(&db.pool, task.id()).await;
    let second = claim(&queue).await.pop().unwrap();
    let result = queue.settle(&second, retry()).await.unwrap();
    assert_eq!(cause_of(&result), Some(TaskFailureCause::AttemptLimitReached));
    assert_worker_state(&db.pool, task.id(), "failed", 2, Some("busy")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::AttemptLimitReached)).await;
    db.close().await;
}

#[tokio::test]
async fn an_expired_lease_fails_the_task_with_lease_expired_only_on_its_last_attempt() {
    let db = Database::new().await;
    let (queue, task, _) = claimed_task(&db, 2).await;
    expire(&db.pool, task.id()).await;
    let report = queue.recover_expired(10).await.unwrap();
    assert_eq!((report.retry_scheduled_count(), report.failures().len()), (1, 0));
    assert_failure_cause(&db.pool, task.id(), None).await;
    make_ready(&db.pool, task.id()).await;
    claim(&queue).await;
    expire(&db.pool, task.id()).await;
    let report = queue.recover_expired(10).await.unwrap();
    assert_eq!(report.failures().len(), 1);
    assert_eq!(report.failures()[0].cause, TaskFailureCause::LeaseExpired);
    assert_worker_state(&db.pool, task.id(), "failed", 2, Some("worker lease expired")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::LeaseExpired)).await;
    db.close().await;
}

#[tokio::test]
async fn the_last_transition_decides_the_cause_after_a_lease_expired_on_an_earlier_attempt() {
    let db = Database::new().await;
    let (queue, task, _) = claimed_task(&db, 3).await;
    expire(&db.pool, task.id()).await;
    queue.recover_expired(10).await.unwrap();
    make_ready(&db.pool, task.id()).await;
    let second = claim(&queue).await.pop().unwrap();
    let result = queue.settle(&second, failed("no")).await.unwrap();
    assert_eq!(cause_of(&result), Some(TaskFailureCause::HandlerFailure));
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::HandlerFailure)).await;
    db.close().await;
}

#[tokio::test]
async fn a_settlement_after_the_lease_was_lost_writes_no_cause() {
    let db = Database::new().await;
    let (queue, task, leased) = claimed_task(&db, 1).await;
    expire(&db.pool, task.id()).await;
    for request in [
        failed("late"),
        retry(),
        SettlementRequest::Unreadable { reason: "late".into() },
    ] {
        assert_eq!(queue.settle(&leased, request).await.unwrap(), SettlementResult::OwnershipLost);
    }
    assert_worker_state(&db.pool, task.id(), "processing", 1, None).await;
    assert_failure_cause(&db.pool, task.id(), None).await;
    db.close().await;
}

/// The gate holds the row while a settlement waits for it and a recovery passes; the gate lets go of the row as it was,
/// so the settlement applies and the next recovery finds nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recovery_passes_the_row_a_waiting_settlement_holds_and_the_settlement_then_applies() {
    let db = Database::new().await;
    let (queue, task, leased) = claimed_task(&db, 1).await;
    let queue = Arc::new(queue);
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE transactional_outbox SET lease_until = now() - interval '1 second' WHERE id = $1")
        .bind(task.id())
        .execute(&mut *gate)
        .await
        .unwrap();
    let settling = tokio::spawn({
        let queue = queue.clone();
        async move { queue.settle(&leased, retry()).await.unwrap() }
    });
    wait_for_blocked_queries(&db.pool, "UPDATE transactional_outbox", 1).await;
    let report = queue.recover_expired(10).await.unwrap();
    assert_eq!(
        report.processed_count(),
        0,
        "the row is held and its committed lease has not run out"
    );
    gate.rollback().await.unwrap();
    let result = settling.await.unwrap();
    assert_eq!(cause_of(&result), Some(TaskFailureCause::AttemptLimitReached));
    assert_worker_state(&db.pool, task.id(), "failed", 1, Some("busy")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::AttemptLimitReached)).await;
    assert_eq!(queue.recover_expired(10).await.unwrap().processed_count(), 0);
    db.close().await;
}

/// The gate ends the lease inside its own transaction and commits: the settlement that waited answers
/// `OwnershipLost`, the row has no cause until the recovery fails it with `lease_expired`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lease_ended_by_the_gate_loses_the_waiting_settlement_and_the_recovery_fails_the_task() {
    let db = Database::new().await;
    let (queue, task, leased) = claimed_task(&db, 1).await;
    let queue = Arc::new(queue);
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE transactional_outbox SET lease_until = now() - interval '1 second' WHERE id = $1")
        .bind(task.id())
        .execute(&mut *gate)
        .await
        .unwrap();
    let settling = tokio::spawn({
        let queue = queue.clone();
        async move { queue.settle(&leased, retry()).await.unwrap() }
    });
    wait_for_blocked_queries(&db.pool, "UPDATE transactional_outbox", 1).await;
    gate.commit().await.unwrap();
    assert_eq!(settling.await.unwrap(), SettlementResult::OwnershipLost);
    assert_worker_state(&db.pool, task.id(), "processing", 1, None).await;
    assert_failure_cause(&db.pool, task.id(), None).await;
    let report = queue.recover_expired(10).await.unwrap();
    assert_eq!(report.failures().len(), 1);
    assert_worker_state(&db.pool, task.id(), "failed", 1, Some("worker lease expired")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::LeaseExpired)).await;
    db.close().await;
}

/// Many tasks on their last attempt whose leases run out at about the time a settlement and a recovery of each start
/// together: each task has at most one confirmed transition and its row holds that one with its cause.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_settlements_and_recoveries_apply_at_most_one_transition_per_task() {
    const TASKS: usize = 30;
    const LEASE_SHORT: Duration = Duration::from_millis(400);
    let db = Database::new().await;
    let queue = Arc::new(PostgresTaskQueue::new(db.pool.clone()));
    for round in 0..3 {
        let new: Vec<NewTask> = (0..TASKS)
            .map(|_| new_task().with_max_attempts(NonZeroU16::new(1).unwrap()))
            .collect();
        enqueue(&db.pool, new).await;
        let leased = queue.claim(&format(), "race", TASKS, LEASE_SHORT).await.unwrap();
        assert_eq!(leased.len(), TASKS, "round {round}");
        tokio::time::sleep(LEASE_SHORT - Duration::from_millis(15)).await;
        let mut settlements = Vec::new();
        for task in leased {
            let queue = queue.clone();
            settlements.push(tokio::spawn(async move {
                let result = queue.settle(&task, retry()).await.unwrap();
                (task.attempt().task_id(), result)
            }));
        }
        let mut recoveries = Vec::new();
        for _ in 0..2 {
            let queue = queue.clone();
            recoveries.push(tokio::spawn(async move {
                let mut failed = Vec::new();
                for _ in 0..30 {
                    failed.extend(queue.recover_expired(TASKS).await.unwrap().failures().to_vec());
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                failed
            }));
        }
        let mut transitions: BTreeMap<Uuid, Vec<TaskFailureCause>> = BTreeMap::new();
        for settlement in settlements {
            let (id, result) = settlement.await.unwrap();
            if let Some(failure) = result.failure() {
                transitions.entry(id).or_default().push(failure.cause);
            }
        }
        for recovery in recoveries {
            for failure in recovery.await.unwrap() {
                transitions.entry(failure.task_id).or_default().push(failure.cause);
            }
        }
        let rows: Vec<(Uuid, String, Option<String>)> = sqlx::query_as(
            "SELECT id, status, failure_cause FROM transactional_outbox WHERE owner IS NOT NULL OR status = 'failed'",
        )
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert!(!rows.is_empty());
        for (id, status, cause) in rows {
            let own = transitions.remove(&id).unwrap_or_default();
            assert!(own.len() <= 1, "two transitions of task {id}: {own:?}");
            match own.first() {
                Some(confirmed) => assert_eq!((status.as_str(), cause.as_deref()), ("failed", Some(confirmed.as_str()))),
                None => assert_eq!((status.as_str(), cause), ("processing", None), "task {id}"),
            }
        }
        tokio::time::sleep(LEASE_SHORT).await;
        queue.recover_expired(TASKS).await.unwrap();
        let rest: i64 = sqlx::query_scalar("SELECT count(*) FROM transactional_outbox WHERE status = 'processing'")
            .fetch_one(&db.pool)
            .await
            .unwrap();
        assert_eq!(rest, 0, "the final recovery fails the rest");
        sqlx::query("DELETE FROM transactional_outbox")
            .execute(&db.pool)
            .await
            .unwrap();
    }
    db.close().await;
}

#[tokio::test]
async fn returning_a_failed_task_clears_its_cause_and_a_new_failure_writes_its_own() {
    let db = Database::new().await;
    let (queue, task, _) = claimed_task(&db, 1).await;
    expire(&db.pool, task.id()).await;
    queue.recover_expired(10).await.unwrap();
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::LeaseExpired)).await;
    let returned = sqlx::query(REQUEUE_FAILED_OUTBOX_TASK)
        .bind(task.id())
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(returned.rows_affected(), 1);
    assert_worker_state(&db.pool, task.id(), "pending", 0, None).await;
    assert_failure_cause(&db.pool, task.id(), None).await;
    let again = claim(&queue).await.pop().unwrap();
    queue.settle(&again, failed("no")).await.unwrap();
    assert_worker_state(&db.pool, task.id(), "failed", 1, Some("no")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::HandlerFailure)).await;
    db.close().await;
}

#[tokio::test]
async fn a_task_of_the_handlers_format_with_a_body_its_type_does_not_read_fails_at_once_without_a_trace_of_the_body() {
    struct Counting(Arc<AtomicUsize>);
    impl TaskHandler<DummyTaskV1> for Counting {
        async fn handle(&self, _: DummyTaskV1, _: &TaskContext, _: TaskCommand) -> TaskResult {
            self.0.fetch_add(1, Ordering::SeqCst);
            TaskResult::Done
        }
    }
    let logged = Logged::capture();
    let db = Database::new().await;
    let unreadable = NewTask::from_payload(format(), json!({"value": {"private_value": "secret@example.com"}}))
        .unwrap()
        .with_max_attempts(NonZeroU16::new(3).unwrap());
    enqueue(&db.pool, vec![unreadable.clone()]).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let dispatcher = TaskDispatcher::try_new(vec![JsonTaskAdapter::<DummyTaskV1, _>::new(Counting(calls.clone()))]).unwrap();
    let pool = TaskWorkerPoolConfig::builder()
        .concurrency(1)
        .buffer_capacity(1)
        .poll_interval(Duration::from_millis(10))
        .handler_timeout(TaskWorkerPoolConfig::default().handler_timeout())
        .lease(TaskWorkerPoolConfig::default().lease())
        .build()
        .unwrap();
    let config = TaskRuntimeConfig::try_new(TaskStorageConfig::default(), pool).unwrap();
    let runtime = task_runtime(
        &db.pool,
        Arc::new(dispatcher),
        config,
        cqrsx_core::task::policy::Policies::default(),
    );
    let shutdown = CancellationToken::new();
    let running = tokio::spawn(runtime.run(shutdown.clone()));
    tokio::time::timeout(Duration::from_secs(10), async {
        while row(&db.pool, unreadable.id()).await.get::<String, _>("status") != "failed" {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the task fails");
    shutdown.cancel();
    running.await.unwrap().unwrap();
    assert_worker_state(
        &db.pool,
        unreadable.id(),
        "failed",
        1,
        Some("invalid dummy_task v1 task payload"),
    )
    .await;
    assert_failure_cause(&db.pool, unreadable.id(), Some(TaskFailureCause::UnreadableTask)).await;
    assert_eq!(calls.load(Ordering::SeqCst), 0, "the handler was not called");
    let lines = logged.lines();
    let line = lines
        .iter()
        .find(|line| line.contains("task failed"))
        .expect("the failure is logged");
    assert!(line.contains("cause=unreadable_task"), "{line}");
    assert!(!line.contains("reason"), "{line}");
    let saved = row(&db.pool, unreadable.id()).await;
    for text in lines
        .iter()
        .cloned()
        .chain([saved.get::<Option<String>, _>("last_error").unwrap()])
    {
        assert!(
            !text.contains("private_value") && !text.contains("secret@example.com"),
            "{text}"
        );
        assert!(!text.contains("expected") && !text.contains("invalid type"), "{text}");
    }
    db.close().await;
}

/// The log lines of the current thread while the value lives, one text per event: the fields as `name=value`. The tests
/// run on one thread, so the tasks the runtime spawns log into it too.
struct Logged {
    lines: Arc<std::sync::Mutex<Vec<String>>>,
    _guard: tracing::subscriber::DefaultGuard,
}

impl Logged {
    fn capture() -> Self {
        let lines = Arc::new(std::sync::Mutex::new(Vec::new()));
        let guard = tracing::subscriber::set_default(Collector(lines.clone()));
        // The callsites that a test of another thread registered before without a subscriber are asked again.
        tracing::callsite::rebuild_interest_cache();
        Self { lines, _guard: guard }
    }

    fn lines(&self) -> Vec<String> {
        self.lines.lock().unwrap().clone()
    }
}

struct Collector(Arc<std::sync::Mutex<Vec<String>>>);

struct Fields(String);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let separator = if self.0.is_empty() { "" } else { " " };
        self.0.push_str(&format!("{separator}{}={value:?}", field.name()));
    }
}

impl tracing::Subscriber for Collector {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

use super::*;
use cqrsx_core::task::policy::{Policies, RetryPause, TaskPolicy};

/// The policies of the queue's tests: the dummy task waits 300 s before its next attempt.
fn dummy_waits_300_s() -> Policies {
    let policy = TaskPolicy::new(RetryPause::fixed(Duration::from_secs(300)), NonZeroU16::new(10).unwrap());
    Policies::builder().task::<DummyTaskV1>(policy).build().unwrap()
}

#[tokio::test]
async fn worker_test_aggregate_covers_success_retry_exhaustion_and_permanent_failure() {
    let db = Database::new().await;
    let queue = Arc::new(PostgresTaskQueue::new(db.pool.clone()));
    let service =
        Arc::new(DefaultTaskExecutor::new(queue.clone(), TaskStorageConfig::default()).with_policies(dummy_waits_300_s()));

    let succeeded = new_task();
    enqueue(&db.pool, vec![succeeded.clone()]).await;
    assert_worker_state(&db.pool, succeeded.id(), "pending", 0, None).await;
    let first = claim(&queue).await.pop().unwrap();
    assert_eq!(first.attempt().task_id(), succeeded.id());
    assert_eq!(first.attempt().number(), 1);
    assert_worker_state(&db.pool, succeeded.id(), "processing", 1, None).await;
    assert!(
        service
            .execute_and_settle(&dispatcher(adapter(TaskResult::Done)), first.clone(), Duration::from_secs(1))
            .await
            .unwrap()
            .is_applied()
    );
    assert_worker_state(&db.pool, succeeded.id(), "completed", 1, None).await;
    assert!(!queue.settle(&first, SettlementRequest::Completed).await.unwrap().is_applied());
    assert_eq!(
        sqlx::query(REQUEUE_FAILED_OUTBOX_TASK)
            .bind(succeeded.id())
            .execute(&db.pool)
            .await
            .unwrap()
            .rows_affected(),
        0
    );
    assert!(claim(&queue).await.is_empty());

    let mut transient = new_task();
    transient = transient.with_max_attempts(NonZeroU16::new(3).unwrap());
    enqueue(&db.pool, vec![transient.clone()]).await;
    let first = claim(&queue).await.pop().unwrap();
    assert!(
        service
            .execute_and_settle(
                &dispatcher(adapter(TaskResult::retry("remote busy"))),
                first.clone(),
                Duration::from_secs(1),
            )
            .await
            .unwrap()
            .is_applied()
    );
    assert_worker_state(&db.pool, transient.id(), "pending", 1, Some("remote busy")).await;
    let available_at = row(&db.pool, transient.id()).await.get::<DateTime<Utc>, _>("available_at");
    assert!(available_at > Utc::now() + chrono::Duration::seconds(299));
    assert!(claim(&queue).await.is_empty());
    make_ready(&db.pool, transient.id()).await;
    let second = claim(&queue).await.pop().unwrap();
    assert_eq!(second.attempt().task_id(), transient.id());
    assert_eq!(second.attempt().number(), 2);
    assert_ne!(second.lease().token(), first.lease().token());
    assert!(
        !queue
            .settle(&first, SettlementRequest::Failed { reason: "stale".into() })
            .await
            .unwrap()
            .is_applied()
    );
    assert_worker_state(&db.pool, transient.id(), "processing", 2, Some("remote busy")).await;
    assert!(
        service
            .execute_and_settle(&dispatcher(adapter(TaskResult::Done)), second, Duration::from_secs(1))
            .await
            .unwrap()
            .is_applied()
    );
    assert_worker_state(&db.pool, transient.id(), "completed", 2, None).await;

    let mut exhausted = new_task();
    exhausted = exhausted.with_max_attempts(NonZeroU16::new(1).unwrap());
    enqueue(&db.pool, vec![exhausted.clone()]).await;
    let claimed = claim(&queue).await.pop().unwrap();
    let exhausted_result = service
        .execute_and_settle(
            &dispatcher(adapter(TaskResult::retry("still unavailable"))),
            claimed,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(exhausted_result.failure().unwrap().task_id, exhausted.id());
    assert_eq!(exhausted_result.failure().unwrap().format, format());
    assert_eq!(exhausted_result.failure().unwrap().attempt_number, 1);
    assert_eq!(exhausted_result.failure().unwrap().cause.as_str(), "attempt_limit_reached");
    assert_worker_state(&db.pool, exhausted.id(), "failed", 1, Some("still unavailable")).await;
    assert_failure_cause(&db.pool, exhausted.id(), Some(TaskFailureCause::AttemptLimitReached)).await;

    let mut permanent = new_task();
    permanent = permanent.with_max_attempts(NonZeroU16::new(5).unwrap());
    enqueue(&db.pool, vec![permanent.clone()]).await;
    let claimed = claim(&queue).await.pop().unwrap();
    let permanent_result = service
        .execute_and_settle(
            &dispatcher(adapter(TaskResult::fail("invalid address"))),
            claimed,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
    assert_eq!(permanent_result.failure().unwrap().task_id, permanent.id());
    assert_eq!(permanent_result.failure().unwrap().cause.as_str(), "handler_failure");
    assert_worker_state(&db.pool, permanent.id(), "failed", 1, Some("invalid address")).await;
    assert_failure_cause(&db.pool, permanent.id(), Some(TaskFailureCause::HandlerFailure)).await;
    assert!(claim(&queue).await.is_empty());
    assert_eq!(queue.recover_expired(10).await.unwrap().processed_count(), 0);
    db.close().await;
}

#[tokio::test]
async fn worker_test_aggregate_covers_lease_recovery_and_fenced_settlement() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let mut task = new_task();
    task = task.with_max_attempts(NonZeroU16::new(2).unwrap());
    enqueue(&db.pool, vec![task.clone()]).await;

    let first = claim(&queue).await.pop().unwrap();
    expire(&db.pool, task.id()).await;
    assert!(!queue.settle(&first, SettlementRequest::Completed).await.unwrap().is_applied());
    assert_worker_state(&db.pool, task.id(), "processing", 1, None).await;
    let first_recovery = queue.recover_expired(1).await.unwrap();
    assert_eq!(first_recovery.processed_count(), 1);
    assert!(first_recovery.failures().is_empty());
    assert_worker_state(&db.pool, task.id(), "pending", 1, Some("worker lease expired")).await;
    assert!(claim(&queue).await.is_empty());

    make_ready(&db.pool, task.id()).await;
    let second = claim(&queue).await.pop().unwrap();
    assert_eq!(second.attempt().number(), 2);
    assert_ne!(first.lease().token(), second.lease().token());
    assert!(!queue.settle(&first, SettlementRequest::Completed).await.unwrap().is_applied());
    assert_worker_state(&db.pool, task.id(), "processing", 2, Some("worker lease expired")).await;
    expire(&db.pool, task.id()).await;
    let exhausted_recovery = queue.recover_expired(1).await.unwrap();
    assert_eq!(exhausted_recovery.processed_count(), 1);
    assert_eq!(exhausted_recovery.failures().len(), 1);
    assert_eq!(exhausted_recovery.failures()[0].task_id, task.id());
    assert_eq!(exhausted_recovery.failures()[0].format, format());
    assert_eq!(exhausted_recovery.failures()[0].attempt_number, 2);
    assert_eq!(exhausted_recovery.failures()[0].cause.as_str(), "lease_expired");
    assert_worker_state(&db.pool, task.id(), "failed", 2, Some("worker lease expired")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::LeaseExpired)).await;
    assert!(
        !queue
            .settle(&second, SettlementRequest::Completed)
            .await
            .unwrap()
            .is_applied()
    );
    assert!(claim(&queue).await.is_empty());
    assert_eq!(queue.recover_expired(1).await.unwrap().processed_count(), 0);
    db.close().await;
}

#[tokio::test]
async fn worker_test_aggregate_retries_timeouts_then_fails_at_attempt_limit() {
    let db = Database::new().await;
    let queue = Arc::new(PostgresTaskQueue::new(db.pool.clone()));
    let service = Arc::new(DefaultTaskExecutor::new(queue.clone(), TaskStorageConfig::default()));
    let mut task = new_task();
    task = task.with_max_attempts(NonZeroU16::new(2).unwrap());
    enqueue(&db.pool, vec![task.clone()]).await;

    let first = claim(&queue).await.pop().unwrap();
    assert!(
        service
            .execute_and_settle(&dispatcher(HangingAdapter), first, Duration::from_millis(5))
            .await
            .unwrap()
            .is_applied()
    );
    assert_worker_state(&db.pool, task.id(), "pending", 1, Some("handler timed out")).await;
    assert_failure_cause(&db.pool, task.id(), None).await;
    assert!(row(&db.pool, task.id()).await.get::<DateTime<Utc>, _>("available_at") > Utc::now());
    assert!(claim(&queue).await.is_empty());

    make_ready(&db.pool, task.id()).await;
    let second = claim(&queue).await.pop().unwrap();
    assert!(
        service
            .execute_and_settle(&dispatcher(HangingAdapter), second, Duration::from_millis(5))
            .await
            .unwrap()
            .is_applied()
    );
    assert_worker_state(&db.pool, task.id(), "failed", 2, Some("handler timed out")).await;
    assert_failure_cause(&db.pool, task.id(), Some(TaskFailureCause::AttemptLimitReached)).await;
    assert!(claim(&queue).await.is_empty());
    db.close().await;
}

#[tokio::test]
async fn worker_test_aggregate_redelivers_after_success_without_acknowledgement() {
    let db = Database::new().await;
    let queue = Arc::new(PostgresTaskQueue::new(db.pool.clone()));
    let service = Arc::new(DefaultTaskExecutor::new(queue.clone(), TaskStorageConfig::default()));
    let task = new_task();
    enqueue(&db.pool, vec![task.clone()]).await;
    let deliveries = Arc::new(AtomicUsize::new(0));
    let handler = CountingAdapter(deliveries.clone());

    let first = claim(&queue).await.pop().unwrap();
    assert_eq!(
        handler
            .invoke(
                &TaskContext::new(first.attempt().clone(), Duration::ZERO),
                TaskCommand::new(first.attempt(), Executors::default())
            )
            .await,
        Ok(TaskResult::Done)
    );
    let handler = dispatcher(handler);
    // The process stops after the side effect, before acknowledging ownership.
    assert_worker_state(&db.pool, task.id(), "processing", 1, None).await;
    expire(&db.pool, task.id()).await;
    assert_eq!(queue.recover_expired(1).await.unwrap().processed_count(), 1);
    assert_worker_state(&db.pool, task.id(), "pending", 1, Some("worker lease expired")).await;
    make_ready(&db.pool, task.id()).await;

    let second = claim(&queue).await.pop().unwrap();
    assert_ne!(first.lease().token(), second.lease().token());
    assert!(!queue.settle(&first, SettlementRequest::Completed).await.unwrap().is_applied());
    assert!(
        service
            .execute_and_settle(&handler, second, Duration::from_secs(1))
            .await
            .unwrap()
            .is_applied()
    );
    assert_eq!(deliveries.load(Ordering::SeqCst), 2);
    assert_worker_state(&db.pool, task.id(), "completed", 2, None).await;
    db.close().await;
}

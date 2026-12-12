use super::*;
use cqrsx_core::worker::queue::TasksWithoutHandler;

/// A task of `task_type` and `task_version`, as a release with that payload type would have planned it.
fn task_of(task_type: &str, task_version: i32) -> NewTask {
    NewTask::from_payload(TaskFormat::try_new(task_type, task_version).unwrap(), json!({})).unwrap()
}

/// Moves the time of the task `id` to `seconds` ago (a negative number: into the future).
async fn due_since(pool: &PgPool, id: Uuid, seconds: i32) {
    sqlx::query("UPDATE transactional_outbox SET available_at = statement_timestamp() - $2 * interval '1 second' WHERE id = $1")
        .bind(id)
        .bind(seconds)
        .execute(pool)
        .await
        .unwrap();
}

/// The formats and the counts alone: the wait is checked apart, it grows with the clock of the server.
fn counted(found: &[TasksWithoutHandler]) -> Vec<(String, u64)> {
    found.iter().map(|tasks| (tasks.format.to_string(), tasks.tasks)).collect()
}

fn pairs(expected: &[(&str, u64)]) -> Vec<(String, u64)> {
    expected
        .iter()
        .map(|(format, tasks)| ((*format).to_owned(), *tasks))
        .collect()
}

#[tokio::test]
async fn the_tasks_without_a_handler_are_the_due_pending_ones_of_the_other_formats_by_format() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let minute = Duration::from_secs(60);
    assert!(
        queue.without_handler(&[], Duration::ZERO).await.unwrap().is_empty(),
        "an empty outbox"
    );
    let handled = [format(), TaskFormat::try_new("mail", 3).unwrap()];
    let (old, older, fresh) = (task_of("refund", 1), task_of("refund", 1), task_of("refund", 1));
    let (later, mail_1, mail_2, mail_3) = (
        task_of("refund", 1),
        task_of("mail", 1),
        task_of("mail", 2),
        task_of("mail", 3),
    );
    // A type that sorts before `mail` by its bytes and after it in most locales.
    let upper = task_of("Zip", 1);
    let known = new_task();
    let tasks = [&old, &older, &fresh, &later, &mail_1, &mail_2, &mail_3, &upper, &known];
    enqueue(&db.pool, tasks.into_iter().cloned().collect()).await;
    for (task, seconds) in [(&old, 90), (&older, 300), (&fresh, 5), (&later, -600)] {
        due_since(&db.pool, task.id(), seconds).await;
    }
    for task in [&mail_1, &mail_2, &mail_3, &upper, &known] {
        due_since(&db.pool, task.id(), 120).await;
    }
    let found = queue.without_handler(&handled, minute).await.unwrap();
    assert_eq!(
        counted(&found),
        pairs(&[("Zip v1", 1), ("mail v1", 1), ("mail v2", 1), ("refund v1", 2)]),
        "by the bytes of the type, then the version; without the handled formats, the fresh task and the one planned for later"
    );
    let refund = &found[3];
    assert!(
        refund.waiting >= Duration::from_secs(300) && refund.waiting < Duration::from_secs(360),
        "the longest wait of the format: {:?}",
        refund.waiting
    );
    assert_eq!(
        counted(&queue.without_handler(&handled, Duration::ZERO).await.unwrap())[3],
        ("refund v1".to_owned(), 3),
        "without a pause the fresh task counts too"
    );
    assert_eq!(
        counted(&queue.without_handler(&[], minute).await.unwrap()),
        pairs(&[
            ("Zip v1", 1),
            ("dummy_task v1", 1),
            ("mail v1", 1),
            ("mail v2", 1),
            ("mail v3", 1),
            ("refund v1", 2)
        ]),
        "a process without handlers: every format"
    );
    // A task in work has an owner and a failed one an operator: neither waits for a handler.
    let refund_format = TaskFormat::try_new("refund", 1).unwrap();
    let claimed = queue.claim(&refund_format, "test", 1, minute).await.unwrap().pop().unwrap();
    assert_eq!(claimed.attempt().task_id(), older.id(), "the oldest first");
    assert_eq!(
        counted(&queue.without_handler(&handled, minute).await.unwrap())[3],
        ("refund v1".to_owned(), 1)
    );
    let failed = SettlementRequest::Failed { reason: "no".into() };
    queue.settle(&claimed, failed).await.unwrap();
    let after = queue.without_handler(&handled, minute).await.unwrap();
    assert_eq!(counted(&after)[3], ("refund v1".to_owned(), 1));
    assert!(after[3].waiting < Duration::from_secs(150), "{:?}", after[3].waiting);
    // The check reads only: every task it counted is as it was.
    for task in [&old, &mail_1, &mail_2, &upper] {
        assert_worker_state(&db.pool, task.id(), "pending", 0, None).await;
    }
    assert_eq!(
        queue.without_handler(&handled, Duration::MAX).await.unwrap_err(),
        TaskProcessingError::InvalidRequest(QueueRequestError::InvalidWaitingTime)
    );
    db.close().await;
}

/// The check takes no lock: it counts a task while another transaction holds its row, as a claim in flight does.
#[tokio::test]
async fn the_check_of_the_tasks_without_a_handler_does_not_wait_for_a_locked_row() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let task = task_of("refund", 1);
    enqueue(&db.pool, vec![task.clone()]).await;
    due_since(&db.pool, task.id(), 120).await;
    let mut gate = db.pool.begin().await.unwrap();
    sqlx::query("UPDATE transactional_outbox SET available_at = statement_timestamp() WHERE id = $1")
        .bind(task.id())
        .execute(&mut *gate)
        .await
        .unwrap();
    let found = tokio::time::timeout(Duration::from_secs(5), queue.without_handler(&[], Duration::from_secs(60)))
        .await
        .expect("the check does not wait for the row")
        .unwrap();
    assert_eq!(
        counted(&found),
        pairs(&[("refund v1", 1)]),
        "the committed row is what the check sees"
    );
    gate.commit().await.unwrap();
    assert!(
        queue.without_handler(&[], Duration::from_secs(60)).await.unwrap().is_empty(),
        "the committed change is seen by the next check"
    );
    db.close().await;
}

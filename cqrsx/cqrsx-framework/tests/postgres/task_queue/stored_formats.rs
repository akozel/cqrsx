//! The formats of the tasks that may still run, read from PostgreSQL: the cases of the queue in memory, then the cases
//! only a server has (the snapshot of a statement, locks, the collation, the roles, the failures of the storage).
use super::*;
use cqrsx_core::worker::queue::{StoredTaskFormat, StoredTaskStatus};
use sqlx::postgres::PgConnectOptions;

const WINDOW: Duration = Duration::from_secs(3 * 24 * 60 * 60);

fn named(task_type: &str, version: i32, status: StoredTaskStatus) -> StoredTaskFormat {
    StoredTaskFormat {
        format: TaskFormat::try_new(task_type, version).unwrap(),
        status,
    }
}

/// `count` tasks of one format in the state `status`, written straight into the outbox: a settled task finished
/// `finished_ago` seconds ago, a task in work holds a lease of a minute, a pending task is due now. A failed task fails
/// with a cause the start check counts (`unreadable_task`). The ids come back.
async fn put(pool: &PgPool, task_type: &str, version: i32, status: &str, count: i64, finished_ago: i64) -> Vec<Uuid> {
    put_failing(
        pool,
        task_type,
        version,
        status,
        TaskFailureCause::UnreadableTask,
        count,
        finished_ago,
    )
    .await
}

/// As [`put`], a failed task failing with `cause`.
async fn put_failing(
    pool: &PgPool,
    task_type: &str,
    version: i32,
    status: &str,
    cause: TaskFailureCause,
    count: i64,
    finished_ago: i64,
) -> Vec<Uuid> {
    sqlx::query_scalar(
        "INSERT INTO transactional_outbox (id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version,
                                            payload, status, finished_at, owner, lease_token, lease_until, attempts,
                                            failure_cause)
         SELECT gen_random_uuid(), 'test', gen_random_uuid()::text, 1, $1, $2, '{}', $3::text,
                CASE WHEN $3::text IN ('completed', 'failed')
                     THEN statement_timestamp() - $4::double precision * interval '1 second' END,
                CASE WHEN $3::text = 'processing' THEN 'w' END,
                CASE WHEN $3::text = 'processing' THEN gen_random_uuid() END,
                CASE WHEN $3::text = 'processing' THEN statement_timestamp() + interval '1 minute' END,
                CASE WHEN $3::text = 'pending' THEN 0 ELSE 1 END,
                CASE WHEN $3::text = 'failed' THEN $6::text END
           FROM generate_series(1, $5::bigint)
         RETURNING id",
    )
    .bind(task_type)
    .bind(version)
    .bind(status)
    .bind(finished_ago)
    .bind(count)
    .bind(cause.as_str())
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn stored(queue: &PostgresTaskQueue) -> Vec<StoredTaskFormat> {
    queue.stored_formats(WINDOW).await.unwrap()
}

use StoredTaskStatus::{Failed, Pending, Processing};

#[tokio::test]
async fn an_empty_outbox_and_one_of_completed_tasks_name_no_format() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    assert!(stored(&queue).await.is_empty());
    put(&db.pool, "mail", 1, "completed", 3, 10).await;
    put(&db.pool, "refund", 2, "completed", 2, 100_000_000).await;
    assert!(stored(&queue).await.is_empty());
    db.close().await;
}

#[tokio::test]
async fn a_pending_task_is_named_whether_its_time_is_long_past_just_now_or_in_the_future() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let past = put(&db.pool, "past", 1, "pending", 1, 0).await;
    put(&db.pool, "now", 1, "pending", 1, 0).await;
    let later = put(&db.pool, "later", 1, "pending", 1, 0).await;
    sqlx::query("UPDATE transactional_outbox SET available_at = statement_timestamp() - interval '30 days' WHERE id = $1")
        .bind(past[0])
        .execute(&db.pool)
        .await
        .unwrap();
    sqlx::query("UPDATE transactional_outbox SET available_at = statement_timestamp() + interval '1 day' WHERE id = $1")
        .bind(later[0])
        .execute(&db.pool)
        .await
        .unwrap();
    assert_eq!(
        stored(&queue).await,
        [
            named("later", 1, Pending),
            named("now", 1, Pending),
            named("past", 1, Pending)
        ]
    );
    db.close().await;
}

#[tokio::test]
async fn a_task_in_work_is_named_while_its_lease_holds_and_after_it_ran_out_until_a_recovery() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let new = new_task();
    enqueue(&db.pool, vec![new.clone()]).await;
    claim(&queue).await;
    let in_work = [named("dummy_task", 1, Processing)];
    assert_eq!(stored(&queue).await, in_work);
    expire(&db.pool, new.id()).await;
    assert_eq!(
        stored(&queue).await,
        in_work,
        "the lease ran out and nothing recovered the task yet"
    );
    queue.recover_expired(10).await.unwrap();
    assert_eq!(stored(&queue).await, [named("dummy_task", 1, Pending)]);
    db.close().await;
}

#[tokio::test]
async fn a_failed_task_is_named_inside_the_window_and_not_outside_it_whatever_the_neighbours_are() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    // The window is three days; a failure a minute inside it and one a minute outside it.
    let (inside, outside) = (3 * 86_400 - 60, 3 * 86_400 + 60);
    put(&db.pool, "a_fresh", 1, "failed", 1, 5).await;
    put(&db.pool, "b_old", 1, "failed", 4, outside).await;
    put(&db.pool, "c_edge", 1, "failed", 1, inside).await;
    put(&db.pool, "d_mixed", 1, "failed", 3, outside).await;
    put(&db.pool, "d_mixed", 1, "failed", 2, 60).await;
    put(&db.pool, "e_old", 1, "failed", 1, outside + 1_000_000).await;
    put(&db.pool, "f_fresh", 1, "failed", 1, 1).await;
    assert_eq!(
        stored(&queue).await,
        [
            named("a_fresh", 1, Failed),
            named("c_edge", 1, Failed),
            named("d_mixed", 1, Failed),
            named("f_fresh", 1, Failed),
        ],
        "the old failures of b_old and e_old stand between fresh ones and hide none of them; d_mixed is named once"
    );
    assert!(
        queue.stored_formats(Duration::ZERO).await.unwrap().is_empty(),
        "with no window no failure counts: each is at least a moment old"
    );
    db.close().await;
}

/// G-44, G-47: a format whose only failures in the window are refusals of the handler is not named; a failure of any
/// other cause names it, and so does one such failure among refusals.
#[tokio::test]
async fn a_format_failed_only_by_the_handler_is_not_named_and_one_failed_by_any_other_cause_is() {
    use TaskFailureCause::{AttemptLimitReached, HandlerFailure, LeaseExpired, UnreadableTask};
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    put_failing(&db.pool, "a_refused", 1, "failed", HandlerFailure, 4, 5).await;
    put_failing(&db.pool, "b_unreadable", 1, "failed", UnreadableTask, 1, 5).await;
    put_failing(&db.pool, "c_limit", 1, "failed", AttemptLimitReached, 1, 5).await;
    put_failing(&db.pool, "d_expired", 1, "failed", LeaseExpired, 1, 5).await;
    put_failing(&db.pool, "e_mixed", 1, "failed", HandlerFailure, 3, 5).await;
    put_failing(&db.pool, "e_mixed", 1, "failed", LeaseExpired, 1, 50).await;
    put_failing(&db.pool, "f_refused_fresh", 1, "failed", HandlerFailure, 2, 1).await;
    assert_eq!(
        stored(&queue).await,
        [
            named("b_unreadable", 1, Failed),
            named("c_limit", 1, Failed),
            named("d_expired", 1, Failed),
            named("e_mixed", 1, Failed),
        ]
    );
    db.close().await;
}

#[tokio::test]
async fn a_format_in_two_and_three_states_is_named_once_per_state_and_a_requeued_task_waits_again() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    put(&db.pool, "mail", 1, "pending", 2, 0).await;
    put(&db.pool, "mail", 1, "processing", 5, 0).await;
    let mail_failed = put(&db.pool, "mail", 1, "failed", 1, 30).await;
    put(&db.pool, "two", 1, "pending", 1, 0).await;
    let two_failed = put(&db.pool, "two", 1, "failed", 1, 30).await;
    assert_eq!(
        stored(&queue).await,
        [
            named("mail", 1, Pending),
            named("mail", 1, Processing),
            named("mail", 1, Failed),
            named("two", 1, Pending),
            named("two", 1, Failed)
        ]
    );
    // The operator returns the failed tasks to the queue with the script of the library.
    for id in mail_failed.into_iter().chain(two_failed) {
        sqlx::query(REQUEUE_FAILED_OUTBOX_TASK)
            .bind(id)
            .execute(&db.pool)
            .await
            .unwrap();
    }
    assert_eq!(
        stored(&queue).await,
        [
            named("mail", 1, Pending),
            named("mail", 1, Processing),
            named("two", 1, Pending)
        ],
        "a returned task is pending and no longer failed"
    );
    db.close().await;
}

#[tokio::test]
async fn every_format_is_found_once_between_formats_with_many_tasks_whatever_its_place_in_the_order() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    // One task first, one in the middle, one last, among formats with thousands of tasks in each of the states.
    put(&db.pool, "aaa_first", 1, "pending", 1, 0).await;
    put(&db.pool, "bbb_many", 1, "pending", 4_000, 0).await;
    put(&db.pool, "mmm_middle", 1, "pending", 1, 0).await;
    put(&db.pool, "nnn_many", 1, "pending", 4_000, 0).await;
    put(&db.pool, "zzz_last", 1, "pending", 1, 0).await;
    put(&db.pool, "bbb_many", 1, "failed", 3_000, 10).await;
    put(&db.pool, "ggg_failed", 1, "failed", 1, 10).await;
    put(&db.pool, "zzz_last", 1, "failed", 1, 10).await;
    assert_eq!(
        stored(&queue).await,
        [
            named("aaa_first", 1, Pending),
            named("bbb_many", 1, Pending),
            named("bbb_many", 1, Failed),
            named("ggg_failed", 1, Failed),
            named("mmm_middle", 1, Pending),
            named("nnn_many", 1, Pending),
            named("zzz_last", 1, Pending),
            named("zzz_last", 1, Failed),
        ]
    );
    db.close().await;
}

/// The versions and the names the order of the answer is held to: the type by its bytes, then the version as a number.
async fn names_and_versions_come_in_the_order_of_bytes_and_numbers(pool: &PgPool) {
    let queue = PostgresTaskQueue::new(pool.clone());
    for version in [10, 2, 1, 3] {
        put(pool, "mail", version, "pending", 2, 0).await;
    }
    put(pool, "mail", 12, "failed", 1, 10).await;
    for name in [
        "mail_digest",
        "Mail",
        "MAIL",
        "é",
        "mail_Z",
        "_underscore",
        "Mail_Digest",
        "zzz",
        "日本",
        "mail__x",
    ] {
        put(pool, name, 1, "pending", 1, 0).await;
    }
    let mut expected: Vec<StoredTaskFormat> = Vec::new();
    let mut names = vec![
        "mail",
        "mail_digest",
        "Mail",
        "MAIL",
        "é",
        "mail_Z",
        "_underscore",
        "Mail_Digest",
        "zzz",
        "日本",
        "mail__x",
    ];
    names.sort_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
    for name in names {
        if name == "mail" {
            expected.extend([1, 2, 3, 10].map(|version| named("mail", version, Pending)));
            expected.push(named("mail", 12, Failed));
        } else {
            expected.push(named(name, 1, Pending));
        }
    }
    assert_eq!(queue.stored_formats(WINDOW).await.unwrap(), expected);
}

#[tokio::test]
async fn the_answer_is_in_the_order_of_type_bytes_and_numeric_versions() {
    let db = Database::new().await;
    names_and_versions_come_in_the_order_of_bytes_and_numbers(&db.pool).await;
    db.close().await;
}

#[tokio::test]
async fn three_hundred_formats_in_each_of_three_states_are_named_once_each_in_order() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    for n in 0..300 {
        put(&db.pool, &format!("p{n:03}"), 1, "pending", 2, 0).await;
        put(&db.pool, &format!("q{n:03}"), 1, "processing", 1, 0).await;
        put(&db.pool, &format!("r{n:03}"), 1, "failed", 2, 5).await;
    }
    let mut expected = Vec::new();
    for (prefix, status) in [('p', Pending), ('q', Processing), ('r', Failed)] {
        expected.extend((0..300).map(|n| named(&format!("{prefix}{n:03}"), 1, status)));
    }
    assert_eq!(stored(&queue).await, expected);
    db.close().await;
}

/// A queue of a few hundred tasks of random formats and states, written with a generator that every run repeats.
async fn random_queue(pool: &PgPool, seed: u64) {
    let mut state = seed;
    let mut next = move |bound: u64| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (state >> 33) % bound
    };
    let types = ["mail", "mail_digest", "Refund", "é", "audit", "zeta"];
    for _ in 0..400 {
        let task_type = types[next(6) as usize];
        let version = next(4) as i32 + 1;
        let (status, ago) = match next(7) {
            0 => ("pending", 0),
            1 => ("processing", 0),
            2 => ("failed", 60),
            3 => ("failed", 10 * 86_400),
            4 => ("completed", 60),
            5 => ("completed", 10 * 86_400),
            _ => ("refused", 60),
        };
        if status == "refused" {
            put_failing(pool, task_type, version, "failed", TaskFailureCause::HandlerFailure, 1, ago).await;
        } else {
            put(pool, task_type, version, status, 1, ago).await;
        }
    }
}

/// The answer against the set a plain `SELECT DISTINCT` finds with the same conditions.
async fn answer_equals_the_distinct_formats(pool: &PgPool) {
    let queue = PostgresTaskQueue::new(pool.clone());
    for seed in 1..=5 {
        sqlx::query("DELETE FROM transactional_outbox").execute(pool).await.unwrap();
        random_queue(pool, seed).await;
        let rows: Vec<(String, i32, String)> = sqlx::query_as(
            "SELECT DISTINCT task_type, task_version, status FROM transactional_outbox
              WHERE status IN ('pending', 'processing')
                 OR (status = 'failed' AND failure_cause <> 'handler_failure'
                     AND finished_at >= statement_timestamp() - interval '1 day')",
        )
        .fetch_all(pool)
        .await
        .unwrap();
        let mut expected: Vec<StoredTaskFormat> = rows
            .into_iter()
            .map(|(task_type, version, status)| {
                let status = match status.as_str() {
                    "pending" => Pending,
                    "processing" => Processing,
                    _ => Failed,
                };
                named(&task_type, version, status)
            })
            .collect();
        expected.sort_by(|a, b| {
            let key = |s: &StoredTaskFormat| (s.format.task_type().as_bytes().to_vec(), s.format.task_version(), s.status);
            key(a).cmp(&key(b))
        });
        let found = queue.stored_formats(Duration::from_secs(86_400)).await.unwrap();
        assert_eq!(found, expected, "seed {seed}");
        assert!(!found.is_empty());
    }
}

#[tokio::test]
async fn the_answer_is_the_set_a_direct_select_distinct_finds_over_random_queues() {
    let db = Database::new().await;
    answer_equals_the_distinct_formats(&db.pool).await;
    db.close().await;
}

#[tokio::test]
async fn the_window_may_be_zero_or_ten_years_and_one_that_does_not_fit_is_refused() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    put(&db.pool, "mail", 1, "failed", 1, 100).await;
    put(&db.pool, "old", 1, "failed", 1, 9 * 365 * 86_400).await;
    let ten_years = Duration::from_secs(3650 * 86_400);
    assert_eq!(
        queue.stored_formats(ten_years).await.unwrap(),
        [named("mail", 1, Failed), named("old", 1, Failed)]
    );
    assert!(queue.stored_formats(Duration::ZERO).await.unwrap().is_empty());
    let largest = Duration::from_millis(i64::MAX as u64);
    assert!(
        queue.stored_formats(largest).await.is_ok(),
        "the largest window the request holds is answered"
    );
    assert_eq!(
        queue
            .stored_formats(Duration::from_millis(i64::MAX as u64 + 1))
            .await
            .unwrap_err(),
        TaskProcessingError::InvalidRequest(QueueRequestError::InvalidFailedWindow)
    );
    assert_eq!(
        queue.stored_formats(Duration::MAX).await.unwrap_err(),
        TaskProcessingError::InvalidRequest(QueueRequestError::InvalidFailedWindow)
    );
    db.close().await;
}

/// P1: the answer is what is committed; a task written by a transaction that is still open is not in it.
#[tokio::test]
async fn a_task_written_by_an_open_transaction_is_named_after_its_commit_and_not_before() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    put(&db.pool, "mail", 1, "pending", 1, 0).await;
    let mut writing = db.pool.begin().await.unwrap();
    put_over(&mut writing, "aaa_open", 1, "pending").await;
    assert_eq!(stored(&queue).await, [named("mail", 1, Pending)]);
    writing.commit().await.unwrap();
    assert_eq!(
        stored(&queue).await,
        [named("aaa_open", 1, Pending), named("mail", 1, Pending)]
    );
    db.close().await;
}

/// One pending task of a format written over `connection`, inside its transaction.
async fn put_over(connection: &mut sqlx::PgConnection, task_type: &str, version: i32, status: &str) {
    sqlx::query(
        "INSERT INTO transactional_outbox (id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version,
                                            payload, status)
         SELECT gen_random_uuid(), 'test', gen_random_uuid()::text, 1, $1, $2, '{}', $3 FROM generate_series(1, 2000)",
    )
    .bind(task_type)
    .bind(version)
    .bind(status)
    .execute(connection)
    .await
    .unwrap();
}

/// P2: a write that rolled back, thousands of tasks of the format first in the order, leaves no format.
#[tokio::test]
async fn a_rolled_back_write_names_no_format_and_loses_none_of_the_others() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    put(&db.pool, "mmm_live", 1, "pending", 3, 0).await;
    put(&db.pool, "zzz_failed", 1, "failed", 1, 10).await;
    let mut writing = db.pool.begin().await.unwrap();
    put_over(&mut writing, "aaa_ghost", 1, "pending").await;
    put_over(&mut writing, "aaa_ghost", 2, "pending").await;
    writing.rollback().await.unwrap();
    assert_eq!(
        stored(&queue).await,
        [named("mmm_live", 1, Pending), named("zzz_failed", 1, Failed)]
    );
    db.close().await;
}

/// P3: workers claim, finish, fail and return tasks while the formats are read. A format whose tasks stay in the queue
/// the whole time is named in every answer, and the read changes nothing.
#[tokio::test]
async fn the_read_names_the_formats_that_stay_while_workers_claim_settle_fail_and_return_tasks() {
    let db = Database::new().await;
    let queue = Arc::new(PostgresTaskQueue::new(db.pool.clone()));
    put(&db.pool, "stays_pending", 1, "pending", 1, 0).await;
    put(&db.pool, "stays_in_work", 1, "processing", 1, 0).await;
    put(&db.pool, "stays_failed", 1, "failed", 1, 5).await;
    let churn = TaskFormat::try_new("churn", 1).unwrap();
    let stop = CancellationToken::new();
    let mut workers = JoinSet::new();
    for worker in 0..3 {
        let (queue, pool, churn, stop) = (queue.clone(), db.pool.clone(), churn.clone(), stop.clone());
        workers.spawn(async move {
            let mut round = 0u64;
            while !stop.is_cancelled() {
                put(&pool, "churn", 1, "pending", 5, 0).await;
                for task in queue
                    .claim(&churn, &format!("w{worker}"), 5, Duration::from_secs(30))
                    .await
                    .unwrap()
                {
                    round += 1;
                    let request = match round % 4 {
                        0 => SettlementRequest::Completed,
                        1 => SettlementRequest::Failed { reason: "no".into() },
                        _ => SettlementRequest::Retry {
                            delay: Duration::ZERO,
                            reason: "again".into(),
                        },
                    };
                    queue.settle(&task, request).await.unwrap();
                }
                // A failed task goes back to the queue, as an operator would return it.
                sqlx::query(
                    "UPDATE transactional_outbox SET status = 'pending', attempts = 0, available_at = statement_timestamp(),
                            finished_at = NULL, last_error = NULL, failure_cause = NULL
                      WHERE id = (SELECT id FROM transactional_outbox WHERE task_type = 'churn' AND status = 'failed' LIMIT 1)",
                )
                .execute(&pool)
                .await
                .unwrap();
            }
        });
    }
    let always = [
        named("stays_failed", 1, Failed),
        named("stays_in_work", 1, Processing),
        named("stays_pending", 1, Pending),
    ];
    let mut checks = 0;
    while checks < 150 {
        let found = stored(&queue).await;
        for format in &always {
            assert!(found.contains(format), "{format:?} is missing from {found:?}");
        }
        let churned: Vec<&StoredTaskFormat> = found.iter().filter(|stored| stored.format == churn).collect();
        let mut states: Vec<StoredTaskStatus> = churned.iter().map(|stored| stored.status).collect();
        states.dedup();
        assert_eq!(states.len(), churned.len(), "one value per state: {found:?}");
        checks += 1;
    }
    stop.cancel();
    while let Some(done) = workers.join_next().await {
        done.unwrap();
    }
    db.close().await;
}

/// P3: the read waits for no locked row and changes nothing: a row under `FOR UPDATE` in an open transaction does not
/// delay it, and the table is the same after it.
#[tokio::test]
async fn the_read_does_not_wait_for_a_locked_row_and_changes_nothing() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let pending = put(&db.pool, "locked_pending", 1, "pending", 1, 0).await;
    put(&db.pool, "locked_in_work", 1, "processing", 1, 0).await;
    let failed = put(&db.pool, "locked_failed", 1, "failed", 1, 5).await;
    let mut holder = db.pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM transactional_outbox WHERE id = ANY($1) FOR UPDATE")
        .bind([pending[0], failed[0]].to_vec())
        .execute(&mut *holder)
        .await
        .unwrap();
    let snapshot = || async {
        let rows: Vec<String> = sqlx::query_scalar("SELECT o::text FROM transactional_outbox AS o ORDER BY id")
            .fetch_all(&db.pool)
            .await
            .unwrap();
        rows
    };
    let before = snapshot().await;
    let found = tokio::time::timeout(Duration::from_secs(5), queue.stored_formats(WINDOW))
        .await
        .expect("the read waits for no lock")
        .unwrap();
    assert_eq!(
        found,
        [
            named("locked_failed", 1, Failed),
            named("locked_in_work", 1, Processing),
            named("locked_pending", 1, Pending)
        ]
    );
    holder.rollback().await.unwrap();
    assert_eq!(snapshot().await, before, "the read changed no row");
    db.close().await;
}

/// P4: a task moves between pending and in work, over and over, while the formats are read. Every answer holds it, in
/// exactly one of the two states.
#[tokio::test]
async fn a_task_that_moves_from_waiting_to_work_is_seen_in_exactly_one_state_by_every_read() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    let id = put(&db.pool, "mover", 1, "pending", 1, 0).await[0];
    put(&db.pool, "zzz_other", 1, "pending", 1, 0).await;
    let stop = CancellationToken::new();
    let mover = {
        let (pool, stop) = (db.pool.clone(), stop.clone());
        tokio::spawn(async move {
            while !stop.is_cancelled() {
                sqlx::query(
                    "UPDATE transactional_outbox SET status = 'processing', owner = 'w', lease_token = gen_random_uuid(),
                            lease_until = statement_timestamp() + interval '1 minute' WHERE id = $1",
                )
                .bind(id)
                .execute(&pool)
                .await
                .unwrap();
                sqlx::query(
                    "UPDATE transactional_outbox SET status = 'pending', owner = NULL, lease_token = NULL, lease_until = NULL
                      WHERE id = $1",
                )
                .bind(id)
                .execute(&pool)
                .await
                .unwrap();
            }
        })
    };
    for _ in 0..300 {
        let found = stored(&queue).await;
        let states: Vec<StoredTaskStatus> = found
            .iter()
            .filter(|stored| stored.format.task_type() == "mover")
            .map(|stored| stored.status)
            .collect();
        assert!(states == [Pending] || states == [Processing], "{found:?}");
        assert!(found.contains(&named("zzz_other", 1, Pending)));
    }
    stop.cancel();
    mover.await.unwrap();
    db.close().await;
}

/// P7: thousands of tasks went through the queue and nothing vacuumed their dead entries from the indexes.
#[tokio::test]
async fn the_answer_is_right_over_thousands_of_dead_entries_nothing_has_vacuumed() {
    let db = Database::new().await;
    let queue = PostgresTaskQueue::new(db.pool.clone());
    sqlx::query("ALTER TABLE transactional_outbox SET (autovacuum_enabled = false)")
        .execute(&db.pool)
        .await
        .unwrap();
    for round in 0..3 {
        put(&db.pool, &format!("dead_{round}"), 1, "pending", 3_000, 0).await;
        for moved in [
            "UPDATE transactional_outbox
                SET status = 'processing', owner = 'w', lease_token = gen_random_uuid(),
                    lease_until = statement_timestamp() + interval '1 minute', attempts = 1
              WHERE task_type LIKE 'dead_%' AND status = 'pending'",
            "UPDATE transactional_outbox
                SET status = 'failed', owner = NULL, lease_token = NULL, lease_until = NULL,
                    finished_at = statement_timestamp() - interval '10 days', failure_cause = 'unreadable_task'
              WHERE task_type LIKE 'dead_%' AND status = 'processing'",
            "UPDATE transactional_outbox SET status = 'completed', finished_at = statement_timestamp(), failure_cause = NULL
              WHERE task_type LIKE 'dead_%' AND status = 'failed'",
        ] {
            sqlx::query(moved).execute(&db.pool).await.unwrap();
        }
    }
    put(&db.pool, "live", 1, "pending", 1, 0).await;
    put(&db.pool, "live", 1, "failed", 1, 1).await;
    assert_eq!(stored(&queue).await, [named("live", 1, Pending), named("live", 1, Failed)]);
    db.close().await;
}

/// P8: the answer does not depend on the collation of the database: the fixture's database sorts by `en_US.utf8`; the
/// same cases pass in a database of the collation `C` and in one that sorts by ICU, which name every format once and in
/// the order of the bytes whatever their own order of the names is.
#[tokio::test]
async fn the_order_and_the_set_are_the_same_in_databases_of_other_collations() {
    let db = Database::new().await;
    let fixture: String = sqlx::query_scalar("SELECT datcollate FROM pg_database WHERE datname = current_database()")
        .fetch_one(&db.pool)
        .await
        .unwrap();
    assert_eq!(fixture, "en_US.utf8", "the fixture's database sorts by the locale");
    names_and_versions_come_in_the_order_of_bytes_and_numbers(&db.pool).await;
    answer_equals_the_distinct_formats(&db.pool).await;
    for (name, provider, definition) in [
        ("collated_c", "c", "LOCALE 'C'"),
        ("collated_icu", "i", "LOCALE 'C' LOCALE_PROVIDER icu ICU_LOCALE 'en-US'"),
    ] {
        sqlx::query(&format!(
            "CREATE DATABASE {name} TEMPLATE template0 ENCODING 'UTF8' {definition}"
        ))
        .execute(&db.pool)
        .await
        .unwrap();
        let options: PgConnectOptions = db.pool.connect_options().as_ref().clone().database(name);
        let other = PgPoolOptions::new().max_connections(2).connect_with(options).await.unwrap();
        sqlx::raw_sql(TRANSACTIONAL_OUTBOX_SCHEMA).execute(&other).await.unwrap();
        let used: String = sqlx::query_scalar("SELECT datlocprovider::text FROM pg_database WHERE datname = current_database()")
            .fetch_one(&other)
            .await
            .unwrap();
        assert_eq!(used, provider, "{name}");
        names_and_versions_come_in_the_order_of_bytes_and_numbers(&other).await;
        answer_equals_the_distinct_formats(&other).await;
        other.close().await;
    }
    db.close().await;
}

/// P9: a storage that fails is `Unavailable` with its category in the log, never an empty answer or a bad row.
#[tokio::test]
async fn a_storage_that_fails_is_unavailable_with_its_category_logged_and_never_an_empty_answer() {
    let db = Database::new().await;
    put(&db.pool, "mail", 1, "pending", 1, 0).await;
    let closed = PostgresTaskQueue::new(db.pool.clone());
    let pool = pool_with(
        &db,
        PgPoolOptions::new().max_connections(1),
        StatementTimeout::Custom(Duration::from_millis(100)),
    )
    .await;
    let slow = PostgresTaskQueue::new(pool.clone());
    let mut blocker = db.pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE transactional_outbox IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let result = tokio::time::timeout(Duration::from_secs(3), slow.stored_formats(WINDOW))
        .await
        .expect("PostgreSQL aborts the statement before the outer deadline");
    assert_eq!(result, Err(TaskProcessingError::Unavailable));
    blocker.rollback().await.unwrap();
    assert_eq!(
        stored(&closed).await,
        [named("mail", 1, Pending)],
        "the read works again once the lock is gone"
    );
    pool.close().await;
    db.pool.close().await;
    assert_eq!(
        closed.stored_formats(WINDOW).await.unwrap_err(),
        TaskProcessingError::Unavailable
    );
}

/// P10: the read needs the right to `SELECT` on the outbox and nothing else.
#[tokio::test]
async fn a_role_with_one_select_on_the_outbox_can_read_the_formats() {
    let db = Database::new().await;
    put(&db.pool, "mail", 1, "pending", 1, 0).await;
    sqlx::raw_sql("CREATE ROLE reader LOGIN PASSWORD 'reader'; GRANT SELECT ON transactional_outbox TO reader;")
        .execute(&db.pool)
        .await
        .unwrap();
    let options: PgConnectOptions = db
        .pool
        .connect_options()
        .as_ref()
        .clone()
        .username("reader")
        .password("reader");
    let pool = PgPoolOptions::new().max_connections(1).connect_with(options).await.unwrap();
    let queue = PostgresTaskQueue::new(pool.clone());
    assert_eq!(stored(&queue).await, [named("mail", 1, Pending)]);
    pool.close().await;
    db.close().await;
}

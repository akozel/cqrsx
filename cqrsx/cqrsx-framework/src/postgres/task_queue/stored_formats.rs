//! The formats of the tasks that may still run: one statement that reads and changes nothing, and walks the indexes
//! from format to format, so that its cost follows the number of formats and of the tasks in work, not of the tasks.
use super::{milliseconds, storage_error};
use crate::postgres::task_queue::PostgresTaskQueue;
use cqrsx_core::{
    task::format::TaskFormat,
    worker::queue::{QueueRequestError, StoredTaskFormat, StoredTaskStatus, TaskProcessingError},
};
use sqlx::{FromRow, PgConnection, Row, postgres::PgRow};
use std::time::Duration;

/// `$1` is the window of the failed tasks in milliseconds. A task its handler refused (`failure_cause` is
/// `handler_failure`) is not read: the partial index of the failed tasks does not hold it, and both steps over the
/// failed tasks repeat the condition of that index, which the planner needs to choose it. The pending and the failed
/// tasks are read one format at a time, each step jumping from the format held to the next above it: over
/// `transactional_outbox_ready_idx` for the pending tasks and over `transactional_outbox_failed_idx` for the failed
/// ones, whose first entry of a format is its latest failure. The tasks in work are few by construction and are read
/// whole over the index of the leases. The columns are compared and ordered as the table's columns are, so that the
/// indexes serve; the code sorts the answer. The age of a failure is compared with the window as a number of
/// milliseconds: a window of any size is answered, where subtracting it from the time would overflow.
const STORED_FORMATS: &str = "
WITH RECURSIVE
pending AS (
    (SELECT task_type, task_version FROM transactional_outbox
     WHERE status = 'pending' ORDER BY task_type, task_version LIMIT 1)
    UNION ALL
    SELECT next.task_type, next.task_version
    FROM pending CROSS JOIN LATERAL (
        SELECT task_type, task_version FROM transactional_outbox
        WHERE status = 'pending' AND (task_type, task_version) > (pending.task_type, pending.task_version)
        ORDER BY task_type, task_version LIMIT 1) AS next
),
failed AS (
    (SELECT task_type, task_version, finished_at FROM transactional_outbox
     WHERE status = 'failed' AND failure_cause <> 'handler_failure'
     ORDER BY task_type, task_version, finished_at DESC LIMIT 1)
    UNION ALL
    SELECT next.task_type, next.task_version, next.finished_at
    FROM failed CROSS JOIN LATERAL (
        SELECT task_type, task_version, finished_at FROM transactional_outbox
        WHERE status = 'failed' AND failure_cause <> 'handler_failure'
          AND (task_type, task_version) > (failed.task_type, failed.task_version)
        ORDER BY task_type, task_version, finished_at DESC LIMIT 1) AS next
)
SELECT task_type, task_version, 'pending' AS status FROM pending
UNION ALL
SELECT task_type, task_version, 'processing' FROM (
    SELECT DISTINCT task_type, task_version FROM transactional_outbox WHERE status = 'processing') AS in_work
UNION ALL
SELECT task_type, task_version, 'failed' FROM failed
WHERE EXTRACT(EPOCH FROM statement_timestamp() - finished_at) * 1000 <= $1::double precision";

/// A row of the answer: a format and the status of the tasks found in it.
struct FormatRow {
    task_type: String,
    task_version: i32,
    status: String,
}

impl FromRow<'_, PgRow> for FormatRow {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            task_type: row.try_get("task_type")?,
            task_version: row.try_get("task_version")?,
            status: row.try_get("status")?,
        })
    }
}

impl FormatRow {
    /// The format and its state; a row that is not a format of a task or one of the three states is an invalid delivery.
    fn into_stored(self) -> Result<StoredTaskFormat, TaskProcessingError> {
        let status = match self.status.as_str() {
            "pending" => StoredTaskStatus::Pending,
            "processing" => StoredTaskStatus::Processing,
            "failed" => StoredTaskStatus::Failed,
            _ => return Err(TaskProcessingError::InvalidDelivery),
        };
        let format = TaskFormat::try_new(self.task_type, self.task_version).map_err(|_| TaskProcessingError::InvalidDelivery)?;
        Ok(StoredTaskFormat { format, status })
    }
}

/// The stored formats over the connection of the caller: the build reads them over the one that asked for the schema.
/// The answer is sorted here, by the bytes of the type, the version and the state, whatever the collation of the database.
pub(crate) async fn stored_formats_over(
    connection: &mut PgConnection,
    failed_within: Duration,
) -> Result<Vec<StoredTaskFormat>, TaskProcessingError> {
    let window = milliseconds(failed_within, QueueRequestError::InvalidFailedWindow)?;
    let rows = sqlx::query_as::<_, FormatRow>(STORED_FORMATS)
        .bind(window)
        .fetch_all(connection)
        .await
        .map_err(|error| storage_error(&error, "stored_formats"))?;
    let mut formats = rows
        .into_iter()
        .map(FormatRow::into_stored)
        .collect::<Result<Vec<StoredTaskFormat>, TaskProcessingError>>()?;
    // `str` orders by bytes.
    formats.sort_by(|a, b| order(a).cmp(&order(b)));
    Ok(formats)
}

/// The place of a format in the answer: its type, its version, the state of its tasks.
fn order(stored: &StoredTaskFormat) -> (&str, i32, StoredTaskStatus) {
    (stored.format.task_type(), stored.format.task_version(), stored.status)
}

pub(super) async fn stored_formats(
    queue: &PostgresTaskQueue,
    failed_within: Duration,
) -> Result<Vec<StoredTaskFormat>, TaskProcessingError> {
    let mut connection = queue
        .pool
        .acquire()
        .await
        .map_err(|error| storage_error(&error, "stored_formats"))?;
    stored_formats_over(&mut connection, failed_within).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use cqrsx_core::worker::queue::settlement::TaskFailureCause;

    #[test]
    fn a_row_that_is_not_a_format_in_one_of_the_three_states_is_an_invalid_delivery() {
        let row = |task_type: &str, task_version, status: &str| FormatRow {
            task_type: task_type.into(),
            task_version,
            status: status.into(),
        };
        for (status, expected) in [
            ("pending", StoredTaskStatus::Pending),
            ("processing", StoredTaskStatus::Processing),
            ("failed", StoredTaskStatus::Failed),
        ] {
            assert_eq!(
                row("mail", 2, status).into_stored(),
                Ok(StoredTaskFormat {
                    format: TaskFormat::try_new("mail", 2).unwrap(),
                    status: expected,
                })
            );
        }
        for invalid in [
            row("", 1, "pending"),
            row("mail", 0, "pending"),
            row("mail", 1, "completed"),
            row("mail", 1, ""),
        ] {
            assert_eq!(invalid.into_stored(), Err(TaskProcessingError::InvalidDelivery));
        }
    }

    /// A database of the canonical outbox on a container, for the plans of the statement.
    async fn database() -> cqrsx_fixtures::postgres::Postgres {
        cqrsx_fixtures::postgres::Postgres::start(
            |options| sqlx::postgres::PgPoolOptions::new().max_connections(2).connect_with(options),
            &[crate::postgres::TRANSACTIONAL_OUTBOX_SCHEMA],
        )
        .await
    }

    /// `tasks` tasks in `status` spread evenly over `formats` formats (`type0`.. at version 1); a failed task fails
    /// with a cause the statement reads.
    async fn fill(pool: &sqlx::PgPool, status: &str, tasks: i64, formats: i64) {
        fill_failing(pool, status, TaskFailureCause::UnreadableTask, tasks, formats).await;
    }

    /// As [`fill`], a failed task failing with `cause`.
    async fn fill_failing(pool: &sqlx::PgPool, status: &str, cause: TaskFailureCause, tasks: i64, formats: i64) {
        sqlx::query(
            "INSERT INTO transactional_outbox (id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version,
                                                payload, status, finished_at, owner, lease_token, lease_until, attempts,
                                                failure_cause)
             SELECT gen_random_uuid(), 'test', gen_random_uuid()::text, 1, 'type' || (n % $3), 1, '{}', $1::text,
                    CASE WHEN $1::text IN ('completed', 'failed') THEN statement_timestamp() - interval '1 minute' END,
                    CASE WHEN $1::text = 'processing' THEN 'w' END,
                    CASE WHEN $1::text = 'processing' THEN gen_random_uuid() END,
                    CASE WHEN $1::text = 'processing' THEN statement_timestamp() + interval '1 minute' END,
                    CASE WHEN $1::text = 'pending' THEN 0 ELSE 1 END,
                    CASE WHEN $1::text = 'failed' THEN $4::text END
               FROM generate_series(1, $2::bigint) AS n",
        )
        .bind(status)
        .bind(tasks)
        .bind(formats)
        .bind(cause.as_str())
        .execute(pool)
        .await
        .unwrap();
    }

    /// The plan of the statement as JSON, with the options of `EXPLAIN` given and `$1` bound to a day of milliseconds
    /// unless the plan is the generic one.
    async fn plan(pool: &sqlx::PgPool, options: &str) -> serde_json::Value {
        let explain = format!("EXPLAIN ({options}) {STORED_FORMATS}");
        if options.contains("GENERIC_PLAN") {
            // A generic plan is planned without the value of `$1`, which only the simple protocol allows in the text.
            let row = sqlx::raw_sql(&explain).fetch_one(pool).await.unwrap();
            return row.try_get::<serde_json::Value, _>(0).unwrap();
        }
        sqlx::query_scalar::<_, serde_json::Value>(&explain)
            .bind(86_400_000.0_f64)
            .fetch_one(pool)
            .await
            .unwrap()
    }

    /// Fails unless `plan` reads the outbox by the indexes the statement is built for and nothing else: the index of the
    /// pending tasks and the index of the failed ones twice each (the first format, then the next one above the format
    /// held), a `LIMIT` over each of those four, and the index of the leases for the tasks in work (which may read the
    /// table's rows by a bitmap of that index). No other index, and no scan of the table.
    fn walks_the_indexes(plan: &serde_json::Value, case: &str) {
        let text = plan.to_string();
        let (mut scans, mut limits) = (Vec::new(), 0);
        let mut nodes = vec![&plan[0]["Plan"]];
        while let Some(node) = nodes.pop() {
            let kind = node["Node Type"].as_str().unwrap();
            match kind {
                "Limit" => limits += 1,
                _ if kind.contains("Index") => scans.push(node["Index Name"].as_str().unwrap().to_owned()),
                _ => assert!(kind != "Seq Scan", "{case} has {kind}: {text}"),
            }
            nodes.extend(node["Plans"].as_array().into_iter().flatten());
        }
        scans.sort();
        let count = |index: &str| scans.iter().filter(|name| *name == index).count();
        assert_eq!(count("transactional_outbox_ready_idx"), 2, "{case}: {text}");
        assert_eq!(count("transactional_outbox_failed_idx"), 2, "{case}: {text}");
        assert!(count("transactional_outbox_expired_idx") >= 1, "{case}: {text}");
        assert_eq!(scans.len(), 4 + count("transactional_outbox_expired_idx"), "{case}: {text}");
        assert_eq!(limits, 4, "{case}: {text}");
    }

    /// The statement walks the indexes of the pending, failed and leased tasks and never the table, whatever the
    /// statistics: those of a table that was analysed, none (a table nothing has vacuumed) and the generic plan of a
    /// prepared statement. Completed tasks are far more than the rest.
    #[tokio::test]
    async fn the_stored_formats_come_out_of_the_indexes_of_the_pending_failed_and_leased_tasks_whatever_the_statistics() {
        let database = database().await;
        let pool = &database.pool;
        sqlx::raw_sql("ALTER TABLE transactional_outbox SET (autovacuum_enabled = false)")
            .execute(pool)
            .await
            .unwrap();
        fill(pool, "completed", 40_000, 7).await;
        fill(pool, "pending", 3_000, 7).await;
        fill(pool, "failed", 3_000, 7).await;
        fill(pool, "processing", 100, 7).await;
        walks_the_indexes(&plan(pool, "FORMAT JSON").await, "no statistics");
        sqlx::raw_sql("ANALYZE transactional_outbox").execute(pool).await.unwrap();
        walks_the_indexes(&plan(pool, "FORMAT JSON").await, "analysed");
        walks_the_indexes(&plan(pool, "GENERIC_PLAN, FORMAT JSON").await, "generic plan");
        database.close().await;
    }

    /// The pages the statement touches follow the number of formats: seven formats of pending and failed tasks cost the
    /// same over a thousand of each and over a hundred thousand of each, give or take two pages a format.
    #[tokio::test]
    async fn the_cost_of_the_stored_formats_follows_the_formats_not_the_tasks() {
        let database = database().await;
        let pool = &database.pool;
        let pages = async || {
            sqlx::raw_sql("VACUUM (ANALYZE) transactional_outbox")
                .execute(pool)
                .await
                .unwrap();
            let plan = plan(pool, "ANALYZE, BUFFERS, FORMAT JSON").await;
            let top = &plan[0]["Plan"];
            let blocks = |name: &str| top[name].as_i64().unwrap();
            blocks("Shared Hit Blocks") + blocks("Shared Read Blocks")
        };
        for status in ["pending", "failed"] {
            fill(pool, status, 1_000, 7).await;
        }
        let small = pages().await;
        for status in ["pending", "failed"] {
            fill(pool, status, 99_000, 7).await;
        }
        let large = pages().await;
        assert!(large < 100, "{large} pages over 200 000 tasks");
        assert!(
            (large - small).abs() <= 2 * 7 * 2,
            "{small} pages over 2 000 tasks, {large} over 200 000"
        );
        database.close().await;
    }

    /// The tasks its handler refused are not in the index of the failed tasks, so thousands of them cost the statement
    /// nothing: the pages it touches are those of the seven formats whatever their number.
    #[tokio::test]
    async fn the_tasks_the_handler_refused_cost_the_stored_formats_nothing() {
        let database = database().await;
        let pool = &database.pool;
        let pages = async || {
            sqlx::raw_sql("VACUUM (ANALYZE) transactional_outbox")
                .execute(pool)
                .await
                .unwrap();
            let plan = plan(pool, "ANALYZE, BUFFERS, FORMAT JSON").await;
            let top = &plan[0]["Plan"];
            let blocks = |name: &str| top[name].as_i64().unwrap();
            blocks("Shared Hit Blocks") + blocks("Shared Read Blocks")
        };
        fill(pool, "pending", 1_000, 7).await;
        fill(pool, "failed", 1_000, 7).await;
        let index_pages = async || -> i64 {
            sqlx::query_scalar("SELECT pg_relation_size('transactional_outbox_failed_idx') / 8192")
                .fetch_one(pool)
                .await
                .unwrap()
        };
        let (small, small_index) = (pages().await, index_pages().await);
        fill_failing(pool, "failed", TaskFailureCause::HandlerFailure, 60_000, 7).await;
        let (large, large_index) = (pages().await, index_pages().await);
        assert_eq!(small_index, large_index, "the index holds none of the refused tasks");
        assert!(
            (large - small).abs() <= 2,
            "{small} pages beside 1 000 failed tasks, {large} beside 61 000 of which 60 000 refused"
        );
        database.close().await;
    }

    /// The failed part of the operator's query of the README reads the index of the failed tasks, as the statement
    /// does, and does not read the table.
    #[tokio::test]
    async fn the_failed_part_of_the_query_of_the_readme_reads_the_index_of_the_failed_tasks() {
        let database = database().await;
        let pool = &database.pool;
        fill(pool, "completed", 20_000, 7).await;
        fill(pool, "failed", 5_000, 7).await;
        fill_failing(pool, "failed", TaskFailureCause::HandlerFailure, 5_000, 7).await;
        sqlx::raw_sql("VACUUM (ANALYZE) transactional_outbox")
            .execute(pool)
            .await
            .unwrap();
        let query = "SELECT task_type, task_version, 'failed', count(*) FROM transactional_outbox \
                     WHERE status = 'failed' AND failure_cause <> 'handler_failure' GROUP BY task_type, task_version";
        let readme = include_str!("../../../README.md");
        let listed = "FROM transactional_outbox WHERE status = 'failed' AND failure_cause <> 'handler_failure'\n\
                      GROUP BY task_type, task_version";
        assert!(readme.contains(listed), "the query of the README is the one measured");
        let plan: serde_json::Value = sqlx::query_scalar(&format!("EXPLAIN (FORMAT JSON) {query}"))
            .fetch_one(pool)
            .await
            .unwrap();
        let (indexes, _, table) = reads(&plan);
        assert_eq!(
            (indexes.as_slice(), table),
            (["transactional_outbox_failed_idx".to_owned()].as_slice(), false),
            "{plan}"
        );
        database.close().await;
    }

    /// The words the schema lists as causes are the words of the code, and the condition of the statement is that of
    /// the index of the schema, with the word of the cause that the start check does not count.
    #[test]
    fn the_cause_words_of_the_schema_and_the_condition_of_the_statement_are_the_words_of_the_code() {
        let schema = crate::postgres::TRANSACTIONAL_OUTBOX_SCHEMA;
        let list = schema
            .split("CHECK (failure_cause IN")
            .nth(1)
            .and_then(|rest| rest.split(')').next())
            .unwrap();
        let listed: Vec<&str> = list.split('\'').skip(1).step_by(2).collect();
        let words: Vec<&str> = TaskFailureCause::ALL.iter().map(|cause| cause.as_str()).collect();
        assert_eq!(listed, words, "the CHECK of failure_cause");
        let condition = format!(
            "status = 'failed' AND failure_cause <> '{}'",
            TaskFailureCause::HandlerFailure.as_str()
        );
        assert_eq!(
            STORED_FORMATS.matches(&condition).count(),
            2,
            "both steps over the failed tasks"
        );
        assert!(schema.contains(&format!("WHERE {condition};")), "the index of the schema");
    }

    /// What the plan reads: the names of the indexes it scans, the number of its sorts and whether it scans a table.
    fn reads(plan: &serde_json::Value) -> (Vec<String>, usize, bool) {
        let (mut indexes, mut sorts, mut table) = (Vec::new(), 0, false);
        let mut nodes = vec![&plan[0]["Plan"]];
        while let Some(node) = nodes.pop() {
            match node["Node Type"].as_str().unwrap() {
                "Sort" | "Incremental Sort" => sorts += 1,
                "Seq Scan" => table = true,
                kind if kind.contains("Index") => indexes.push(node["Index Name"].as_str().unwrap().to_owned()),
                _ => {}
            }
            nodes.extend(node["Plans"].as_array().into_iter().flatten());
        }
        (indexes, sorts, table)
    }

    /// What the probe of the schema accepts as the index of the failed tasks is what the statement walks, and what it
    /// refuses the statement does not walk: an index under another name; an index whose last column ascends, over which
    /// the statement would sort the failed tasks; an index of another collation than its column.
    #[tokio::test]
    async fn the_index_the_probe_accepts_is_the_index_the_statement_walks() {
        use crate::postgres::open::probe;
        let database = database().await;
        let pool = &database.pool;
        let outbox = [("transactional_outbox", "task_type, task_version, finished_at")];
        fill(pool, "completed", 20_000, 7).await;
        fill(pool, "failed", 5_000, 7).await;
        let cases = [
            (
                "DROP INDEX transactional_outbox_failed_idx",
                "(task_type, task_version, finished_at DESC)",
                true,
            ),
            ("DROP INDEX v", "(task_type, task_version, finished_at)", false),
            (
                "DROP INDEX v",
                "(task_type COLLATE \"C\", task_version, finished_at DESC)",
                false,
            ),
        ];
        for (before, definition, accepted) in cases {
            sqlx::raw_sql(&format!(
                "{before}; CREATE INDEX v ON transactional_outbox {definition} \
                 WHERE status = 'failed' AND failure_cause <> 'handler_failure'; ANALYZE transactional_outbox"
            ))
            .execute(pool)
            .await
            .unwrap();
            let (indexes, sorts, table) = reads(&plan(pool, "FORMAT JSON").await);
            assert_eq!(probe(pool, &outbox).await.is_ok(), accepted, "{definition}");
            let walked = indexes.iter().filter(|name| *name == "v").count();
            if accepted {
                assert_eq!((walked, sorts, table), (2, 1, false), "{definition}: {indexes:?}");
            } else {
                // Whatever it reads the failed tasks by, it sorts them or reads the table itself: the one sort left is
                // that of the tasks in work.
                assert!(sorts > 1 || table || walked < 2, "{definition}: {indexes:?} {sorts} {table}");
            }
        }
        database.close().await;
    }
}

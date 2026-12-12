//! The pending tasks of the formats the caller has no handler for: one statement that reads and changes nothing.
use super::{milliseconds, storage_error};
use crate::postgres::task_queue::PostgresTaskQueue;
use cqrsx_core::{
    task::format::TaskFormat,
    worker::queue::{QueueRequestError, TaskProcessingError, TasksWithoutHandler},
};
use sqlx::{FromRow, Row, postgres::PgRow};
use std::time::Duration;

struct WaitingRow {
    task_type: String,
    task_version: i32,
    tasks: i64,
    waiting_ms: i64,
}

impl FromRow<'_, PgRow> for WaitingRow {
    fn from_row(row: &PgRow) -> Result<Self, sqlx::Error> {
        Ok(Self {
            task_type: row.try_get("task_type")?,
            task_version: row.try_get("task_version")?,
            tasks: row.try_get("tasks")?,
            waiting_ms: row.try_get("waiting_ms")?,
        })
    }
}

impl WaitingRow {
    fn into_tasks(self) -> Result<TasksWithoutHandler, TaskProcessingError> {
        let invalid = |_| TaskProcessingError::InvalidDelivery;
        Ok(TasksWithoutHandler {
            format: TaskFormat::try_new(self.task_type, self.task_version).map_err(|_| TaskProcessingError::InvalidDelivery)?,
            tasks: u64::try_from(self.tasks).map_err(invalid)?,
            waiting: Duration::from_millis(u64::try_from(self.waiting_ms).map_err(invalid)?),
        })
    }
}

pub(super) async fn without_handler(
    queue: &PostgresTaskQueue,
    handled: &[TaskFormat],
    waiting: Duration,
) -> Result<Vec<TasksWithoutHandler>, TaskProcessingError> {
    let types: Vec<&str> = handled.iter().map(TaskFormat::task_type).collect();
    let versions: Vec<i32> = handled.iter().map(TaskFormat::task_version).collect();
    // The pending rows whose time came at least `waiting` ago, without those of the handled formats, counted by
    // format over the index of the claims. The types are ordered by their bytes, as the queue in memory orders them.
    let rows = sqlx::query_as::<_, WaitingRow>(
        r#"
        SELECT o.task_type, o.task_version, count(*) AS tasks,
               (EXTRACT(EPOCH FROM statement_timestamp() - min(o.available_at)) * 1000)::bigint AS waiting_ms
        FROM transactional_outbox AS o
        WHERE o.status = 'pending'
          AND o.available_at <= statement_timestamp() - $1 * interval '1 millisecond'
          AND NOT EXISTS (
              SELECT 1 FROM unnest($2::text[], $3::integer[]) AS handled (task_type, task_version)
              WHERE handled.task_type = o.task_type AND handled.task_version = o.task_version
          )
        GROUP BY o.task_type, o.task_version
        ORDER BY o.task_type COLLATE "C", o.task_version
    "#,
    )
    .bind(milliseconds(waiting, QueueRequestError::InvalidWaitingTime)?)
    .bind(types)
    .bind(versions)
    .fetch_all(&queue.pool)
    .await
    .map_err(|error| storage_error(&error, "without_handler"))?;
    rows.into_iter().map(WaitingRow::into_tasks).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_that_is_not_a_count_of_a_format_is_an_invalid_delivery() {
        let row = |task_type: &str, task_version, tasks, waiting_ms| WaitingRow {
            task_type: task_type.into(),
            task_version,
            tasks,
            waiting_ms,
        };
        assert_eq!(
            row("mail", 2, 3, 61_500).into_tasks(),
            Ok(TasksWithoutHandler {
                format: TaskFormat::try_new("mail", 2).unwrap(),
                tasks: 3,
                waiting: Duration::from_millis(61_500),
            })
        );
        for invalid in [
            row("", 1, 1, 0),
            row("mail", 0, 1, 0),
            row("mail", 1, -1, 0),
            row("mail", 1, 1, -1),
        ] {
            assert_eq!(invalid.into_tasks(), Err(TaskProcessingError::InvalidDelivery));
        }
    }
}

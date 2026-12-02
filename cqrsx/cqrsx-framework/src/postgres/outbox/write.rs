//! Compile a checked write into one atomic modifying CTE statement.
use super::write_plan::SnapshotWrite;
use crate::postgres::storage_failure::storage_failure;
use chrono::{DateTime, Utc};
use cqrsx_core::{
    domain::aggregate::Aggregate,
    journal::{PersistenceError, serialized_event::SerializedEvent},
    task::{NewTask, TaskSchedule},
};
use sqlx::{PgPool, Postgres, QueryBuilder, Row};
use uuid::Uuid;
/// The JSON text is cast, `::json`, as in the event repository's own statements (`SqlTexts`): checked once, stored as
/// it is.
fn append_snapshot<'args, A: Aggregate>(snapshot: &'args SnapshotWrite, query: &mut QueryBuilder<'args, Postgres>) {
    match snapshot {
        SnapshotWrite::None => {}
        SnapshotWrite::Insert {
            aggregate_id,
            payload,
            format,
            revision,
            last_sequence,
        } => {
            query.push("written_snapshot AS (INSERT INTO snapshots (aggregate_type, aggregate_id, last_sequence, revision, format, payload) VALUES (");
            query
                .push_bind(A::TYPE)
                .push(", ")
                .push_bind(aggregate_id.as_str())
                .push(", ")
                .push_bind(*last_sequence)
                .push(", ")
                .push_bind(*revision)
                .push(", ")
                .push_bind(format.as_str())
                .push(", ")
                .push_bind(payload.as_str())
                .push("::json) RETURNING 1), ");
        }
        SnapshotWrite::Update {
            aggregate_id,
            payload,
            format,
            revision,
            last_sequence,
        } => {
            query.push("written_snapshot AS (UPDATE snapshots SET last_sequence = ");
            query
                .push_bind(*last_sequence)
                .push(", revision = ")
                .push_bind(*revision)
                .push(", format = ")
                .push_bind(format.as_str())
                .push(", payload = ")
                .push_bind(payload.as_str())
                .push("::json WHERE aggregate_type = ")
                .push_bind(A::TYPE)
                .push(" AND aggregate_id = ")
                .push_bind(aggregate_id.as_str())
                .push(" AND revision = ")
                .push_bind(*revision - 1)
                .push(" RETURNING 1), ");
        }
    }
}
fn schedule_parts(schedule: &TaskSchedule) -> (Option<DateTime<Utc>>, f64) {
    // The schedule constructor already checked the conversion of the delay.
    (
        schedule.time(),
        schedule.delay().map_or(0.0, |delay| delay.as_millis() as f64),
    )
}
pub(super) async fn persist_one<A: Aggregate>(
    pool: &PgPool,
    tasks: &[NewTask],
    event: &SerializedEvent,
    sequence: i64,
    snapshot: SnapshotWrite,
) -> Result<(), PersistenceError> {
    let has_snapshot = match snapshot {
        SnapshotWrite::None => false,
        SnapshotWrite::Insert { .. } | SnapshotWrite::Update { .. } => true,
    };
    let mut query = QueryBuilder::<Postgres>::new("WITH ");
    append_snapshot::<A>(&snapshot, &mut query);
    query.push("written_events AS (INSERT INTO events (aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload, metadata) ");
    if has_snapshot {
        query.push("SELECT * FROM (");
    }
    query.push_values(std::iter::once(event), |mut row, event| {
        row.push_bind(A::TYPE)
            .push_bind(&event.aggregate_id)
            .push_bind(sequence)
            .push_bind(&event.event_type)
            .push_bind(event.event_version)
            .push_bind(Uuid::from(event.command_id))
            .push_bind(Uuid::from(event.correlation_id))
            .push_bind(event.recorded_at)
            .push_bind(event.payload.as_str())
            .push_unseparated("::json")
            .push_bind(event.metadata.as_str())
            .push_unseparated("::json");
    });
    if has_snapshot {
        query.push(") AS input(aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload, metadata) WHERE EXISTS (SELECT 1 FROM written_snapshot)");
    } else {
        // A taken key (the sequence or the command of the aggregate) inserts nothing instead of failing the
        // statement: no server error, no aborted transaction, no dead row. The count below reports the conflict.
        // With a snapshot the conflict must stay an error, so that the snapshot rolls back with the event.
        query.push(" ON CONFLICT DO NOTHING");
    }
    query.push(" RETURNING sequence)");
    if !tasks.is_empty() {
        query.push(", written_tasks AS (INSERT INTO transactional_outbox (id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version, payload, metadata, available_at, max_attempts) ");
        query.push("SELECT id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version, payload, metadata, COALESCE(scheduled_at, statement_timestamp() + delay_ms * interval '1 millisecond'), max_attempts FROM (");
        query.push_values(tasks, |mut row, task| {
            let (at, delay_ms) = schedule_parts(task.schedule());
            row.push_bind(task.id())
                .push_bind(A::TYPE)
                .push_bind(&event.aggregate_id)
                .push_bind(sequence)
                .push_bind(task.format().task_type())
                .push_bind(task.format().task_version())
                .push_bind(task.payload())
                .push_bind(task.metadata())
                .push_bind(at)
                .push_bind(delay_ms)
                .push_bind(i32::from(task.max_attempts().get()));
        });
        query.push(") AS input(id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version, payload, metadata, scheduled_at, delay_ms, max_attempts) WHERE EXISTS (SELECT 1 FROM written_events) RETURNING id)");
    }
    // One written row means the write won: the event without a snapshot, the snapshot (which its
    // event follows) with one.
    match snapshot {
        SnapshotWrite::None => query.push(" SELECT (SELECT COUNT(*) FROM written_events)::bigint AS written"),
        SnapshotWrite::Insert { .. } | SnapshotWrite::Update { .. } => {
            query.push(" SELECT COUNT(*)::bigint AS written FROM written_snapshot")
        }
    };
    let row = query.build().fetch_one(pool).await.map_err(map_sqlx_error)?;
    match row.try_get::<i64, _>("written").map_err(map_sqlx_error)? {
        1 => Ok(()),
        _ => Err(PersistenceError::Conflict),
    }
}
fn map_sqlx_error(error: sqlx::Error) -> PersistenceError {
    // A conflict is a unique violation on `events` or `snapshots`, not on a key of a given name: `events` has two unique keys,
    // the primary key and the command index, and a violation of either is the conflict (G-32); the name of a key depends on who
    // created it. A violation on `transactional_outbox` (the same task id twice) stays technical.
    let is_optimistic_conflict = matches!(
        &error,
        sqlx::Error::Database(database_error)
            if database_error.kind() == sqlx::error::ErrorKind::UniqueViolation
                && matches!(database_error.table(), Some("events" | "snapshots"))
    );
    if is_optimistic_conflict {
        return PersistenceError::Conflict;
    }
    if matches!(&error, sqlx::Error::Io(_) | sqlx::Error::Tls(_)) {
        return PersistenceError::Connection(Box::new(storage_failure(error)));
    }
    PersistenceError::Unexpected(Box::new(storage_failure(error)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Fault {
        kind: sqlx::error::ErrorKind,
        table: &'static str,
    }

    impl std::fmt::Display for Fault {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("fault")
        }
    }

    impl std::error::Error for Fault {}

    impl sqlx::error::DatabaseError for Fault {
        fn message(&self) -> &str {
            "fault"
        }

        fn table(&self) -> Option<&str> {
            Some(self.table)
        }

        fn constraint(&self) -> Option<&str> {
            Some("a_key_with_any_name")
        }

        fn kind(&self) -> sqlx::error::ErrorKind {
            match self.kind {
                sqlx::error::ErrorKind::UniqueViolation => sqlx::error::ErrorKind::UniqueViolation,
                _ => sqlx::error::ErrorKind::Other,
            }
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }
    }

    fn violation(kind: sqlx::error::ErrorKind, table: &'static str) -> PersistenceError {
        map_sqlx_error(sqlx::Error::Database(Box::new(Fault { kind, table })))
    }

    #[test]
    fn a_unique_violation_on_the_event_or_snapshot_table_is_a_conflict_whatever_the_key_is_called() {
        for table in ["events", "snapshots"] {
            let result = violation(sqlx::error::ErrorKind::UniqueViolation, table);
            assert!(matches!(result, PersistenceError::Conflict), "{table}");
        }
    }

    #[test]
    fn other_unique_violations_and_other_errors_on_those_tables_stay_unexpected() {
        let result = violation(sqlx::error::ErrorKind::UniqueViolation, "transactional_outbox");
        assert!(matches!(result, PersistenceError::Unexpected(_)));
        let result = violation(sqlx::error::ErrorKind::CheckViolation, "events");
        assert!(matches!(result, PersistenceError::Unexpected(_)));
    }

    #[test]
    fn maps_non_connection_database_errors_to_unexpected_errors() {
        let result = map_sqlx_error(sqlx::Error::RowNotFound);

        assert!(matches!(result, PersistenceError::Unexpected(_)));
    }

    #[test]
    fn maps_io_errors_to_connection_errors() {
        let result = map_sqlx_error(sqlx::Error::Io(std::io::Error::new(
            std::io::ErrorKind::ConnectionRefused,
            "test connection refused",
        )));

        assert!(matches!(result, PersistenceError::Connection(_)));
    }

    #[test]
    fn tls_failures_preserve_the_source_as_connection_errors() {
        let result = map_sqlx_error(sqlx::Error::Tls(Box::new(std::io::Error::other("TLS handshake failed"))));
        let PersistenceError::Connection(source) = result else {
            panic!("TLS failures must not become optimistic conflicts");
        };
        let failure = source.downcast_ref::<cqrsx_core::diagnostics::StorageFailure>().unwrap();
        assert_eq!(failure.category(), "tls");
        assert!(matches!(
            failure.cause().downcast_ref::<sqlx::Error>(),
            Some(sqlx::Error::Tls(_))
        ));
    }

    #[test]
    fn technical_failures_reach_the_logs_of_the_core_with_their_category() {
        let failure = |result: &PersistenceError| match result {
            PersistenceError::Connection(source) | PersistenceError::Unexpected(source) => source
                .downcast_ref::<cqrsx_core::diagnostics::StorageFailure>()
                .map(|f| f.category()),
            _ => None,
        };
        assert_eq!(failure(&map_sqlx_error(sqlx::Error::PoolClosed)), Some("pool_closed"));
        assert_eq!(
            failure(&map_sqlx_error(sqlx::Error::Io(std::io::Error::other("closed")))),
            Some("io")
        );
    }
}

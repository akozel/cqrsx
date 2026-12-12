//! Opening the pools of a framework over PostgreSQL and asking the database for the tables the stores need, with the error of
//! both.

use super::{HISTORY_POOL, MAIN_POOL, PROJECTION_POOL, PostgresPools, settings::DATABASE_URL};
use crate::{process::FailureCause, settings::Settings, stores::ProjectionStoreKind};
use sqlx::{PgConnection, PgPool, Postgres, pool::PoolConnection, postgres::PgConnectOptions};
use thiserror::Error;

/// The tables a framework over PostgreSQL asks for at start, with their columns: those of the journal and the outbox,
/// and with views in PostgreSQL those of the checkpoints and the table of each view of `names`.
pub(super) fn tables_to_probe(views: Option<ProjectionStoreKind>, names: &[&'static str]) -> Vec<(&'static str, &'static str)> {
    let journal = JOURNAL_TABLES.into_iter();
    #[cfg(feature = "projections-postgres")]
    if matches!(views, Some(ProjectionStoreKind::Postgres)) {
        let tables_of_views = names.iter().map(|&name| (name, VIEW_COLUMNS));
        return journal.chain(CHECKPOINT_TABLES).chain(tables_of_views).collect();
    }
    // Without views in PostgreSQL the database holds the journal alone.
    let _ = (views, names);
    journal.collect()
}

/// Why PostgreSQL did not open at the build: the URL of the settings, a pool, or a table of the schema.
#[derive(Debug, Error)]
pub enum PostgresOpenError {
    #[error("{variable}: {source}")]
    Url { variable: String, source: sqlx::Error },
    /// The pool (`main`, `projection` or `history`) that could not connect.
    #[error("{}", pool_text(pool, source))]
    Pool { pool: &'static str, source: sqlx::Error },
    /// A table of the framework's schemas or of a view is missing or lacks a column, or the database refused it.
    #[error("the table `{table}`: {source}")]
    Schema { table: &'static str, source: sqlx::Error },
}

fn pool_text(pool: &str, source: &sqlx::Error) -> String {
    match pool {
        MAIN_POOL => format!("cannot connect to PostgreSQL: {source}"),
        other => format!("cannot connect the {other} pool to PostgreSQL: {source}"),
    }
}

impl PostgresOpenError {
    /// What kind of failure it is: a URL that does not parse is the configuration; a pool and the schema as the database
    /// answered.
    pub fn cause(&self) -> FailureCause {
        match self {
            Self::Url { .. } => FailureCause::Configuration,
            Self::Pool { source, .. } => connection_failure_cause(source),
            Self::Schema { source, .. } => schema_failure_cause(source),
        }
    }
}

/// SQLSTATE of PostgreSQL that no new start mends: the password (`28P01`), the authorization (`28000`), a database that
/// does not exist (`3D000`).
const REFUSED_BY_CONFIGURATION: [&str; 3] = ["28P01", "28000", "3D000"];

/// SQLSTATE of a schema that is not the one the stores need: a table missing (`42P01`), a column missing (`42703`),
/// a table not granted (`42501`).
const SCHEMA_REFUSED: [&str; 3] = ["42P01", "42703", "42501"];

/// A table missing, lacking a column or not granted is the configuration; the rest as a connection's failure.
fn schema_failure_cause(error: &sqlx::Error) -> FailureCause {
    match error {
        sqlx::Error::Database(database) if database.code().is_some_and(|code| SCHEMA_REFUSED.contains(&code.as_ref())) => {
            FailureCause::Configuration
        }
        other => connection_failure_cause(other),
    }
}

/// A connection refused for its credentials, its database or its options (TLS among them) is the configuration; a
/// database not reachable is a failure of the moment.
fn connection_failure_cause(error: &sqlx::Error) -> FailureCause {
    match error {
        sqlx::Error::Configuration(_) | sqlx::Error::Tls(_) => FailureCause::Configuration,
        sqlx::Error::Database(database)
            if database
                .code()
                .is_some_and(|code| REFUSED_BY_CONFIGURATION.contains(&code.as_ref())) =>
        {
            FailureCause::Configuration
        }
        _ => FailureCause::Runtime,
    }
}

/// Opens the pools the settings plan, over the database of the settings, in the order main, projection, history: each
/// opens one connection, so an unreachable database fails here.
pub(super) async fn open_pools(settings: &Settings) -> Result<PostgresPools, PostgresOpenError> {
    let postgres = settings.postgres();
    let plan = postgres.pool_plan(settings.application_name());
    let connection = postgres
        .url()
        .parse::<PgConnectOptions>()
        .map_err(|source| PostgresOpenError::Url {
            variable: settings.variable(DATABASE_URL),
            source,
        })?
        .application_name(&plan.application_name);
    let main = plan
        .main
        .connect(connection.clone())
        .await
        .map_err(|source| PostgresOpenError::Pool { pool: MAIN_POOL, source })?;
    let projection = plan
        .projection
        .connect(connection.clone())
        .await
        .map_err(|source| PostgresOpenError::Pool {
            pool: PROJECTION_POOL,
            source,
        })?;
    let history = plan
        .history
        .connect(connection)
        .await
        .map_err(|source| PostgresOpenError::Pool {
            pool: HISTORY_POOL,
            source,
        })?;
    Ok(PostgresPools {
        main,
        projection,
        history,
    })
}

/// The tables of the journal and the outbox (`sql/001`, `sql/002`) with their columns: what [`probe`] asks of the
/// database. A test holds them to the canonical schemas.
pub(crate) const JOURNAL_TABLES: [(&str, &str); 3] = [
    (
        "events",
        "aggregate_type, aggregate_id, sequence, event_type, event_version, command_id, correlation_id, recorded_at, payload, \
         metadata, tx",
    ),
    (
        "snapshots",
        "aggregate_type, aggregate_id, last_sequence, revision, format, payload",
    ),
    (
        "transactional_outbox",
        "id, aggregate_type, aggregate_id, aggregate_sequence, task_type, task_version, payload, metadata, status, \
         created_at, available_at, finished_at, attempts, max_attempts, last_error, failure_cause, owner, lease_token, \
         lease_until",
    ),
];

/// The tables of the checkpoints (`sql/003`) with their columns, for views in PostgreSQL.
#[cfg(feature = "projections-postgres")]
pub(crate) const CHECKPOINT_TABLES: [(&str, &str); 2] = [
    (
        "projection_checkpoints",
        "projection, aggregate_type, position, delivered, rebuild_requested, rebuild_pace_ms, rebuild_cursor, rebuilt, \
         owner, lease_token, lease_until, failures, last_error, updated_at",
    ),
    (
        "projection_rebuild_keys",
        "projection, aggregate_type, aggregate_id, requested_at",
    ),
];

/// The columns of the table of a view in PostgreSQL ([`view_repository::PostgresViewRepository`]).
#[cfg(feature = "projections-postgres")]
pub(crate) const VIEW_COLUMNS: &str = "view_id, revision, last_sequence, payload";

/// The unique key of the journal `events` must hold: one event of an aggregate per command.
const COMMAND_KEY_COLUMNS: &str = "aggregate_type, aggregate_id, command_id";

/// Whether `events` has a valid unique index over exactly the columns `aggregate_type`, `aggregate_id` and
/// `command_id` (in any order, no more, no predicate, no expression), found by its columns and not by its name.
const COMMAND_KEY_QUERY: &str = "SELECT EXISTS (
  SELECT 1
    FROM pg_index AS i
    WHERE i.indrelid = 'events'::regclass
      AND i.indisunique AND i.indisvalid
      AND i.indpred IS NULL AND i.indexprs IS NULL
      AND i.indnatts = 3 AND i.indnkeyatts = 3
      AND (SELECT array_agg(a.attname::text ORDER BY a.attname)
             FROM pg_attribute AS a
             WHERE a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey::int2[]))
          = ARRAY['aggregate_id', 'aggregate_type', 'command_id']::text[]
)";

/// Asks for the unique index over the columns of [`COMMAND_KEY_COLUMNS`] on `events`, which the journal's guarantee of one
/// event of an aggregate per command stands on.
async fn probe_command_key(connection: &mut PgConnection) -> Result<(), PostgresOpenError> {
    let schema = |source| PostgresOpenError::Schema { table: "events", source };
    let found: bool = sqlx::query_scalar(COMMAND_KEY_QUERY)
        .fetch_one(connection)
        .await
        .map_err(schema)?;
    if found {
        return Ok(());
    }
    Err(schema(sqlx::Error::Configuration(
        format!("no unique index on ({COMMAND_KEY_COLUMNS})").into(),
    )))
}

/// The columns of the index `events` must hold for its stored formats, in the order of the index.
const FORMAT_INDEX_COLUMNS: &str = "aggregate_type, event_type, event_version";

/// Whether `events` has a valid B-tree index over exactly the columns of [`FORMAT_INDEX_COLUMNS`] in that order, all
/// ascending, without a predicate, an expression or an included column; found by its columns and not by its name. Each
/// column of the index has the collation of its column of the table: the statement of the stored formats compares and
/// orders in the collation of the table's column, and PostgreSQL does not walk an index of another collation for it (it
/// sorts the events of the type at every format instead). That collation is deterministic: one that is not would
/// merge formats the statement must tell apart.
const FORMAT_INDEX_QUERY: &str = "SELECT EXISTS (
  SELECT 1
    FROM pg_index AS i
    JOIN pg_class AS c ON c.oid = i.indexrelid
    JOIN pg_am AS m ON m.oid = c.relam
    WHERE i.indrelid = 'events'::regclass
      AND m.amname = 'btree'
      AND i.indisvalid
      AND i.indpred IS NULL AND i.indexprs IS NULL
      AND i.indnatts = 3 AND i.indnkeyatts = 3
      AND (SELECT array_agg(a.attname::text ORDER BY k.place)
             FROM unnest(i.indkey::int2[], i.indcollation::oid[]) WITH ORDINALITY AS k(attnum, sorted_by, place)
             JOIN pg_attribute AS a
               ON a.attrelid = i.indrelid AND a.attnum = k.attnum AND a.attcollation = k.sorted_by)
          = ARRAY['aggregate_type', 'event_type', 'event_version']::text[]
      AND i.indoption = '0 0 0'::int2vector
      AND NOT EXISTS (SELECT 1
                        FROM unnest(i.indcollation::oid[]) AS used(id)
                        JOIN pg_collation AS l ON l.oid = used.id
                        WHERE NOT l.collisdeterministic)
)";

/// Asks for the index over the columns of [`FORMAT_INDEX_COLUMNS`] on `events`, which the query of the stored formats
/// jumps along.
async fn probe_format_index(connection: &mut PgConnection) -> Result<(), PostgresOpenError> {
    let schema = |source| PostgresOpenError::Schema { table: "events", source };
    let found: bool = sqlx::query_scalar(FORMAT_INDEX_QUERY)
        .fetch_one(connection)
        .await
        .map_err(schema)?;
    if found {
        return Ok(());
    }
    Err(schema(sqlx::Error::Configuration(
        format!("no index on ({FORMAT_INDEX_COLUMNS})").into(),
    )))
}

/// The columns and the condition of the index `transactional_outbox` must hold for its failed tasks, in the order of the
/// index, for the text of the refusal.
const FAILED_INDEX: &str =
    "(task_type, task_version, finished_at DESC) where status = 'failed' and failure_cause <> 'handler_failure'";

/// Whether `transactional_outbox` has a valid B-tree index over exactly the columns `task_type`, `task_version` and
/// `finished_at` in that order, the first two ascending and the last descending, for the rows whose status is `failed`
/// and whose cause is not `handler_failure` and no others, without an expression or an included column; found by its
/// columns and its condition and not by its name. Each column of the index has the collation of its column of the
/// table, as for the index of the formats: the statement of the stored task formats walks the index by the order of
/// the table's columns. The condition is compared as the database prints it, without parentheses and blanks.
const FAILED_INDEX_QUERY: &str = "SELECT EXISTS (
  SELECT 1
    FROM pg_index AS i
    JOIN pg_class AS c ON c.oid = i.indexrelid
    JOIN pg_am AS m ON m.oid = c.relam
    WHERE i.indrelid = 'transactional_outbox'::regclass
      AND m.amname = 'btree'
      AND i.indisvalid
      AND i.indexprs IS NULL
      AND i.indnatts = 3 AND i.indnkeyatts = 3
      AND regexp_replace(pg_get_expr(i.indpred, i.indrelid), '[()[:space:]]', '', 'g')
          = 'status=''failed''::textANDfailure_cause<>''handler_failure''::text'
      AND (SELECT array_agg(a.attname::text ORDER BY k.place)
             FROM unnest(i.indkey::int2[], i.indcollation::oid[]) WITH ORDINALITY AS k(attnum, sorted_by, place)
             JOIN pg_attribute AS a
               ON a.attrelid = i.indrelid AND a.attnum = k.attnum AND a.attcollation = k.sorted_by)
          = ARRAY['task_type', 'task_version', 'finished_at']::text[]
      AND i.indoption = '0 0 3'::int2vector
      AND NOT EXISTS (SELECT 1
                        FROM unnest(i.indcollation::oid[]) AS used(id)
                        JOIN pg_collation AS l ON l.oid = used.id
                        WHERE NOT l.collisdeterministic)
)";

/// Asks for the index of the failed tasks on `transactional_outbox`, which the statement of the stored task formats
/// jumps along.
async fn probe_failed_index(connection: &mut PgConnection) -> Result<(), PostgresOpenError> {
    let schema = |source| PostgresOpenError::Schema {
        table: "transactional_outbox",
        source,
    };
    let found: bool = sqlx::query_scalar(FAILED_INDEX_QUERY)
        .fetch_one(connection)
        .await
        .map_err(schema)?;
    if found {
        return Ok(());
    }
    Err(schema(sqlx::Error::Configuration(
        format!("no index on {FAILED_INDEX}").into(),
    )))
}

/// Asks the database at start for every table of `tables` with its columns, reading no row: a schema not applied, a
/// table of a view not created or a column missing fails the build ([`PostgresOpenError::Schema`]) instead of every command,
/// task and processor after the start. Of `events` it asks also for the unique index over a command of an aggregate and for
/// the index of the stored formats, of `transactional_outbox` for the index of the failed tasks. It returns the
/// connection it asked over: the caller asks the journal for its stored formats, and then the queue for the formats of
/// its tasks, over the same one.
pub(super) async fn probe(
    pool: &PgPool,
    tables: &[(&'static str, &'static str)],
) -> Result<PoolConnection<Postgres>, PostgresOpenError> {
    // One connection for every question of the start: a pool gives a connection back in the background, so a query per
    // acquire could open more connections than the plan's one.
    let mut connection = pool
        .acquire()
        .await
        .map_err(|source| PostgresOpenError::Pool { pool: MAIN_POOL, source })?;
    for &(table, columns) in tables {
        sqlx::raw_sql(&format!("SELECT {columns} FROM {table} LIMIT 0"))
            .execute(&mut *connection)
            .await
            .map_err(|source| PostgresOpenError::Schema { table, source })?;
        match table {
            "events" => {
                probe_command_key(&mut connection).await?;
                probe_format_index(&mut connection).await?;
            }
            "transactional_outbox" => probe_failed_index(&mut connection).await?,
            _ => {}
        }
    }
    Ok(connection)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[cfg(feature = "projections-postgres")]
    use crate::postgres::PROJECTION_CHECKPOINTS_SCHEMA;
    use crate::postgres::{EVENT_STORE_SCHEMA, TRANSACTIONAL_OUTBOX_SCHEMA};
    use sqlx::postgres::PgPoolOptions;

    /// The table of the halls, in the shape `PostgresViewRepository` reads.
    #[cfg(feature = "projections-postgres")]
    const HALLS_TABLE: &str = "CREATE TABLE halls (view_id TEXT COLLATE \"C\" PRIMARY KEY, revision BIGINT, \
                               last_sequence BIGINT NOT NULL DEFAULT 0, payload JSON NOT NULL)";

    /// A database on a container with every schema of the framework, for a build that asks it for its tables.
    async fn journal_database() -> cqrsx_fixtures::postgres::Postgres {
        let schemas = [
            EVENT_STORE_SCHEMA,
            TRANSACTIONAL_OUTBOX_SCHEMA,
            #[cfg(feature = "projections-postgres")]
            PROJECTION_CHECKPOINTS_SCHEMA,
        ];
        cqrsx_fixtures::postgres::Postgres::start(
            |options| PgPoolOptions::new().max_connections(2).connect_with(options),
            &schemas,
        )
        .await
    }

    /// G-46: a journal that stops answering after the probe of the schema fails the build as a failure of the moment.
    /// The connection the probe returned is ended by the server before the stored formats are read over it.
    #[tokio::test]
    async fn a_journal_that_stops_answering_after_the_probe_is_a_failure_of_the_moment() {
        use crate::{
            build::{
                BuildError,
                formats::{FormatSource, JournalChecker, check_stored_formats},
            },
            postgres::event_repository::PostgresEventRepository,
            process::FailureCause,
            test_support::Show,
        };
        let database = journal_database().await;
        let mut connection = probe(&database.pool, &JOURNAL_TABLES).await.unwrap();
        let backend: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        let ended: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(backend)
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert!(ended);
        let journal = PostgresEventRepository::new(database.pool.clone());
        let mut source = FormatSource::Postgres {
            journal: &journal,
            connection: &mut connection,
        };
        let failed = check_stored_formats(&mut source, &[JournalChecker::of::<Show>()])
            .await
            .unwrap_err();
        assert!(
            matches!(
                &failed,
                BuildError::StoredFormats {
                    aggregate_type: "show",
                    ..
                }
            ),
            "{failed:?}"
        );
        assert_eq!(failed.cause(), FailureCause::Runtime);
        assert!(
            failed
                .to_string()
                .starts_with("the stored formats of the journal of `show` could not be read: "),
            "{failed}"
        );
        drop(connection);
        database.close().await;
    }

    /// G-44: a queue that stops answering after the probe of the schema fails the build as a failure of the moment. The
    /// connection the probe returned is ended by the server before the formats of the tasks are read over it.
    #[tokio::test]
    async fn a_queue_that_stops_answering_after_the_probe_is_a_failure_of_the_moment() {
        use crate::{
            build::{
                BuildError,
                formats::{TaskFormatSource, check_stored_task_formats},
            },
            process::FailureCause,
        };
        use cqrsx_core::task::format::TaskFormat;
        let database = journal_database().await;
        let mut connection = probe(&database.pool, &JOURNAL_TABLES).await.unwrap();
        let backend: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *connection)
            .await
            .unwrap();
        let ended: bool = sqlx::query_scalar("SELECT pg_terminate_backend($1)")
            .bind(backend)
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert!(ended);
        let handled = [TaskFormat::try_new("record_ticket", 1).unwrap()];
        let mut source = TaskFormatSource::Postgres(&mut connection);
        let failed = check_stored_task_formats(&mut source, &handled, std::time::Duration::from_secs(60))
            .await
            .unwrap_err();
        assert!(matches!(&failed, BuildError::StoredTaskFormats { .. }), "{failed:?}");
        assert_eq!(failed.cause(), FailureCause::Runtime);
        assert!(
            failed
                .to_string()
                .starts_with("the formats of the tasks in the queue could not be read: "),
            "{failed}"
        );
        drop(connection);
        database.close().await;
    }

    /// The probe asks for the columns of the canonical schemas, no more and no fewer; a table missing or lacking a
    /// column fails it as the configuration.
    #[tokio::test]
    async fn the_probe_holds_to_the_canonical_schemas_and_refuses_what_is_missing() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        let tables = [
            JOURNAL_TABLES[0],
            JOURNAL_TABLES[1],
            JOURNAL_TABLES[2],
            #[cfg(feature = "projections-postgres")]
            CHECKPOINT_TABLES[0],
            #[cfg(feature = "projections-postgres")]
            CHECKPOINT_TABLES[1],
        ];
        for (table, columns) in &tables {
            let mut canonical: Vec<String> =
                sqlx::query_scalar("SELECT column_name::text FROM information_schema.columns WHERE table_name = $1")
                    .bind(table)
                    .fetch_all(&database.pool)
                    .await
                    .unwrap();
            canonical.sort();
            let mut probed: Vec<String> = columns.split(',').map(|column| column.trim().to_owned()).collect();
            probed.sort();
            assert_eq!(
                probed, canonical,
                "the probe of `{table}` asks for the columns of the canonical schema"
            );
        }
        probe(&database.pool, &tables).await.unwrap();
        #[cfg(feature = "projections-postgres")]
        {
            let halls = [("halls", VIEW_COLUMNS)];
            let missing = probe(&database.pool, &halls).await.unwrap_err();
            assert!(
                matches!(missing, PostgresOpenError::Schema { table: "halls", .. }),
                "{missing:?}"
            );
            assert_eq!(missing.cause(), FailureCause::Configuration);
            sqlx::raw_sql(HALLS_TABLE).execute(&database.pool).await.unwrap();
            probe(&database.pool, &halls).await.unwrap();
            sqlx::raw_sql("ALTER TABLE halls DROP COLUMN last_sequence")
                .execute(&database.pool)
                .await
                .unwrap();
            let lacking = probe(&database.pool, &halls).await.unwrap_err();
            assert!(lacking.to_string().contains("last_sequence"), "{lacking}");
            assert_eq!(lacking.cause(), FailureCause::Configuration);
        }
        // A journal of a schema without the format of a snapshot is refused, naming the column.
        sqlx::raw_sql("ALTER TABLE snapshots DROP COLUMN format")
            .execute(&database.pool)
            .await
            .unwrap();
        let lacking = probe(&database.pool, &[JOURNAL_TABLES[1]]).await.unwrap_err();
        assert!(lacking.to_string().contains("format"), "{lacking}");
        assert!(
            matches!(lacking, PostgresOpenError::Schema { table: "snapshots", .. }),
            "{lacking:?}"
        );
        assert_eq!(lacking.cause(), FailureCause::Configuration);
        sqlx::raw_sql("ALTER TABLE snapshots ADD COLUMN format text NOT NULL DEFAULT ''")
            .execute(&database.pool)
            .await
            .unwrap();
        sqlx::raw_sql("DROP TABLE transactional_outbox")
            .execute(&database.pool)
            .await
            .unwrap();
        let missing = probe(&database.pool, &JOURNAL_TABLES).await.unwrap_err();
        assert!(
            missing.to_string().starts_with("the table `transactional_outbox`: "),
            "{missing}"
        );
        assert_eq!(missing.cause(), FailureCause::Configuration);
        database.close().await;
    }

    /// A journal whose `events` table lacks the command id, the correlation id or the time of the write is refused,
    /// naming the column, as the configuration.
    #[tokio::test]
    async fn an_events_table_without_a_column_of_the_command_is_refused_naming_it() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        for column in ["command_id", "correlation_id", "recorded_at"] {
            sqlx::raw_sql(&format!("ALTER TABLE events DROP COLUMN {column}"))
                .execute(&database.pool)
                .await
                .unwrap();
            let lacking = probe(&database.pool, &JOURNAL_TABLES).await.unwrap_err();
            assert!(
                matches!(lacking, PostgresOpenError::Schema { table: "events", .. }),
                "{lacking:?}"
            );
            assert!(lacking.to_string().contains(column), "{lacking}");
            assert_eq!(lacking.cause(), FailureCause::Configuration);
            let restored = match column {
                "recorded_at" => "timestamptz",
                _ => "uuid",
            };
            sqlx::raw_sql(&format!("ALTER TABLE events ADD COLUMN {column} {restored}"))
                .execute(&database.pool)
                .await
                .unwrap();
            if column == "command_id" {
                // Dropping the column dropped the unique index over it.
                sqlx::raw_sql(COMMAND_INDEX).execute(&database.pool).await.unwrap();
            }
            probe(&database.pool, &JOURNAL_TABLES).await.unwrap();
        }
        database.close().await;
    }

    /// The canonical unique index of the commands of an aggregate, as `sql/001` creates it.
    const COMMAND_INDEX: &str = "CREATE UNIQUE INDEX events_command_idx ON events (aggregate_type, aggregate_id, command_id)";

    /// The check of the unique index of the commands, over a connection of `pool`.
    async fn command_key(pool: &PgPool) -> Result<(), PostgresOpenError> {
        let mut connection = pool.acquire().await.unwrap();
        probe_command_key(&mut connection).await
    }

    /// The canonical schema creates the unique index of the commands, and the probe finds it.
    #[tokio::test]
    async fn the_canonical_schema_has_the_unique_index_of_the_commands_and_the_probe_finds_it() {
        let database = journal_database().await;
        let (unique, columns): (bool, Vec<String>) = sqlx::query_as(
            "SELECT i.indisunique, array_agg(a.attname::text ORDER BY a.attnum)
               FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = ANY (i.indkey::int2[])
               WHERE i.indexrelid = 'events_command_idx'::regclass
               GROUP BY i.indisunique",
        )
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert!(unique);
        assert_eq!(columns, ["aggregate_type", "aggregate_id", "command_id"]);
        command_key(&database.pool).await.unwrap();
        database.close().await;
    }

    /// A database without the index is refused naming the three columns, as the configuration; the index is found by its
    /// columns, so any name and any order of them is accepted, and nothing that only looks like it is.
    #[tokio::test]
    async fn the_unique_index_of_the_commands_is_found_by_its_columns_and_nothing_else_stands_in_for_it() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        let pool = &database.pool;
        let drop_all = || async {
            sqlx::raw_sql("DROP INDEX IF EXISTS events_command_idx; DROP INDEX IF EXISTS other_idx")
                .execute(pool)
                .await
                .unwrap();
        };
        let refused = |result: Result<(), PostgresOpenError>, why: &str| {
            let error = result.expect_err(why);
            assert!(
                matches!(error, PostgresOpenError::Schema { table: "events", .. }),
                "{why}: {error:?}"
            );
            assert!(
                error
                    .to_string()
                    .contains("no unique index on (aggregate_type, aggregate_id, command_id)"),
                "{why}: {error}"
            );
            assert_eq!(error.cause(), FailureCause::Configuration, "{why}");
        };

        drop_all().await;
        refused(command_key(pool).await, "no index");
        for (why, index) in [
            (
                "not unique",
                "CREATE INDEX other_idx ON events (aggregate_type, aggregate_id, command_id)",
            ),
            (
                "another set of columns",
                "CREATE UNIQUE INDEX other_idx ON events (aggregate_type, aggregate_id, event_type)",
            ),
            (
                "more columns",
                "CREATE UNIQUE INDEX other_idx ON events (aggregate_type, aggregate_id, command_id, sequence)",
            ),
            (
                "fewer columns",
                "CREATE UNIQUE INDEX other_idx ON events (aggregate_id, command_id)",
            ),
            (
                "partial",
                "CREATE UNIQUE INDEX other_idx ON events (aggregate_type, aggregate_id, command_id) WHERE sequence > 0",
            ),
            (
                "an expression",
                "CREATE UNIQUE INDEX other_idx ON events (aggregate_type, aggregate_id, (command_id::text))",
            ),
            (
                "an included column",
                "CREATE UNIQUE INDEX other_idx ON events (aggregate_type, aggregate_id, command_id) INCLUDE (sequence)",
            ),
        ] {
            sqlx::raw_sql(index).execute(pool).await.unwrap();
            refused(command_key(pool).await, why);
            drop_all().await;
        }

        sqlx::raw_sql(COMMAND_INDEX).execute(pool).await.unwrap();
        command_key(pool).await.unwrap();
        sqlx::raw_sql("UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'events_command_idx'::regclass")
            .execute(pool)
            .await
            .unwrap();
        refused(command_key(pool).await, "an index that is not valid");
        drop_all().await;

        sqlx::raw_sql("CREATE UNIQUE INDEX other_idx ON events (command_id, aggregate_id, aggregate_type)")
            .execute(pool)
            .await
            .unwrap();
        command_key(pool).await.unwrap();
        database.close().await;
    }

    /// A probe that asks for `events` asks for its unique index too; the check of the index on a database without `events`
    /// fails with the driver's error.
    #[tokio::test]
    async fn the_probe_of_the_journal_fails_without_the_unique_index_and_a_missing_events_table_is_a_schema_error() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        sqlx::raw_sql("DROP INDEX events_command_idx")
            .execute(&database.pool)
            .await
            .unwrap();
        let missing = probe(&database.pool, &JOURNAL_TABLES).await.unwrap_err();
        assert!(
            matches!(missing, PostgresOpenError::Schema { table: "events", .. }),
            "{missing:?}"
        );
        // Without `events` the question of the index is the driver's error, still the configuration.
        sqlx::raw_sql("DROP TABLE events").execute(&database.pool).await.unwrap();
        let no_table = command_key(&database.pool).await.unwrap_err();
        assert!(
            matches!(no_table, PostgresOpenError::Schema { table: "events", .. }),
            "{no_table:?}"
        );
        assert!(!no_table.to_string().contains("no unique index"), "{no_table}");
        assert_eq!(no_table.cause(), FailureCause::Configuration);
        database.close().await;
    }

    /// The check of the index of the formats, over a connection of `pool`.
    async fn format_index(pool: &PgPool) -> Result<(), PostgresOpenError> {
        let mut connection = pool.acquire().await.unwrap();
        probe_format_index(&mut connection).await
    }

    /// The canonical schema creates the index of the formats, over its three columns in order, and the probe finds it.
    #[tokio::test]
    async fn the_canonical_schema_has_the_index_of_the_formats_and_the_probe_finds_it() {
        let database = journal_database().await;
        let columns: Vec<String> = sqlx::query_scalar(
            "SELECT a.attname::text
               FROM pg_index i
               CROSS JOIN LATERAL unnest(i.indkey::int2[]) WITH ORDINALITY AS k(attnum, place)
               JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = k.attnum
               WHERE i.indexrelid = 'events_format_idx'::regclass
               ORDER BY k.place",
        )
        .fetch_all(&database.pool)
        .await
        .unwrap();
        assert_eq!(columns, ["aggregate_type", "event_type", "event_version"]);
        let definition: String = sqlx::query_scalar("SELECT indexdef FROM pg_indexes WHERE indexname = 'events_format_idx'")
            .fetch_one(&database.pool)
            .await
            .unwrap();
        assert!(definition.contains("USING btree"), "{definition}");
        format_index(&database.pool).await.unwrap();
        probe(&database.pool, &JOURNAL_TABLES).await.unwrap();
        database.close().await;
    }

    /// A journal without the index of the formats is refused by the probe of its tables, as the configuration, with the
    /// three columns in the text.
    #[tokio::test]
    async fn the_probe_of_the_journal_fails_without_the_index_of_the_formats() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        sqlx::raw_sql("DROP INDEX events_format_idx")
            .execute(&database.pool)
            .await
            .unwrap();
        let missing = probe(&database.pool, &JOURNAL_TABLES).await.unwrap_err();
        assert!(
            matches!(missing, PostgresOpenError::Schema { table: "events", .. }),
            "{missing:?}"
        );
        assert!(
            missing
                .to_string()
                .ends_with("no index on (aggregate_type, event_type, event_version)"),
            "{missing}"
        );
        assert_eq!(missing.cause(), FailureCause::Configuration);
        database.close().await;
    }

    /// The index of the formats is found by its columns in their order: any name, the collation of its columns whatever
    /// that is; nothing that only looks like it is accepted: another order, fewer or more columns, an included column, a
    /// predicate, an expression, a descending column, another access method, a collation other than the column's (the
    /// statement of the formats does not walk such an index), a collation that does not tell names apart, an index that
    /// is not valid.
    #[tokio::test]
    async fn the_index_of_the_formats_is_found_by_its_columns_in_their_order_and_nothing_else_stands_in_for_it() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        let pool = &database.pool;
        sqlx::raw_sql("DROP INDEX events_format_idx").execute(pool).await.unwrap();
        sqlx::raw_sql("CREATE COLLATION ignore_case (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
            .execute(pool)
            .await
            .unwrap();
        let cases = [
            ("(aggregate_type, event_type, event_version)", true),
            ("(aggregate_type, event_type COLLATE \"C\", event_version)", false),
            ("(aggregate_type COLLATE \"C\", event_type, event_version)", false),
            ("(event_type, aggregate_type, event_version)", false),
            ("(aggregate_type, event_type)", false),
            ("(aggregate_type, event_type, event_version, sequence)", false),
            ("(aggregate_type, event_type, event_version) INCLUDE (sequence)", false),
            ("(aggregate_type, event_type, event_version) WHERE event_version > 1", false),
            ("(aggregate_type, lower(event_type), event_version)", false),
            ("(aggregate_type, event_type DESC, event_version)", false),
            ("USING hash (event_type)", false),
            ("(aggregate_type, event_type COLLATE ignore_case, event_version)", false),
        ];
        for (definition, found) in cases {
            sqlx::raw_sql(&format!("CREATE INDEX v ON events {definition}"))
                .execute(pool)
                .await
                .unwrap();
            let result = format_index(pool).await;
            if found {
                result.unwrap_or_else(|error| panic!("{definition}: {error}"));
            } else {
                let error = result.expect_err(definition);
                assert!(
                    matches!(error, PostgresOpenError::Schema { table: "events", .. }),
                    "{definition}: {error:?}"
                );
                assert!(
                    error
                        .to_string()
                        .ends_with("no index on (aggregate_type, event_type, event_version)"),
                    "{definition}: {error}"
                );
                assert_eq!(error.cause(), FailureCause::Configuration, "{definition}");
            }
            sqlx::raw_sql("DROP INDEX v").execute(pool).await.unwrap();
        }
        // The right columns, but an index the database does not use (a failed build leaves one so).
        sqlx::raw_sql("CREATE INDEX v ON events (aggregate_type, event_type, event_version)")
            .execute(pool)
            .await
            .unwrap();
        format_index(pool).await.unwrap();
        sqlx::raw_sql("UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'v'::regclass")
            .execute(pool)
            .await
            .unwrap();
        format_index(pool).await.unwrap_err();
        // A column declared with a collation of its own: the index of that collation is the one, of another is not.
        sqlx::raw_sql(
            "DROP INDEX v; \
             ALTER TABLE events ALTER COLUMN event_type TYPE text COLLATE \"C\"; \
             CREATE INDEX v ON events (aggregate_type, event_type, event_version)",
        )
        .execute(pool)
        .await
        .unwrap();
        format_index(pool).await.unwrap();
        sqlx::raw_sql(
            "DROP INDEX v; CREATE INDEX v ON events (aggregate_type, event_type COLLATE \"en-US-x-icu\", event_version)",
        )
        .execute(pool)
        .await
        .unwrap();
        format_index(pool).await.unwrap_err();
        database.close().await;
    }

    /// The word of the cause the index of the failed tasks leaves out is the word of the code, in the text of the probe
    /// and in the text of its refusal.
    #[test]
    fn the_probe_of_the_failed_index_names_the_cause_the_start_check_does_not_count() {
        use cqrsx_core::worker::queue::settlement::TaskFailureCause;
        let word = TaskFailureCause::HandlerFailure.as_str();
        assert!(
            FAILED_INDEX_QUERY.contains(&format!("failure_cause<>''{word}''::text")),
            "the query of the probe"
        );
        assert!(
            FAILED_INDEX.ends_with(&format!("failure_cause <> '{word}'")),
            "the text of the refusal"
        );
    }

    /// The check of the index of the failed tasks, over a connection of `pool`.
    async fn failed_index(pool: &PgPool) -> Result<(), PostgresOpenError> {
        let mut connection = pool.acquire().await.unwrap();
        probe_failed_index(&mut connection).await
    }

    /// The canonical schema creates the index of the failed tasks over its three columns, the last descending, for the
    /// failed rows alone, and the probe finds it; the probe of the journal asks for it.
    #[tokio::test]
    async fn the_canonical_schema_has_the_index_of_the_failed_tasks_and_the_probe_finds_it() {
        let database = journal_database().await;
        let (definition, predicate, options): (String, String, String) = sqlx::query_as(
            "SELECT x.indexdef, pg_get_expr(i.indpred, i.indrelid), i.indoption::text
               FROM pg_indexes x
               JOIN pg_index i ON i.indexrelid = x.indexname::regclass
               WHERE x.indexname = 'transactional_outbox_failed_idx'",
        )
        .fetch_one(&database.pool)
        .await
        .unwrap();
        assert!(
            definition.contains("USING btree (task_type, task_version, finished_at DESC)"),
            "{definition}"
        );
        assert_eq!(
            predicate, "((status = 'failed'::text) AND (failure_cause <> 'handler_failure'::text))",
            "the text the probe compares, parentheses and blanks apart"
        );
        assert_eq!(
            options, "0 0 3",
            "the last column descends, nulls first as the database sorts a descending column"
        );
        failed_index(&database.pool).await.unwrap();
        probe(&database.pool, &JOURNAL_TABLES).await.unwrap();
        database.close().await;
    }

    /// A journal without the index of the failed tasks is refused by the probe of its tables, as the configuration, with
    /// the columns and the condition in the text.
    #[tokio::test]
    async fn the_probe_of_the_journal_fails_without_the_index_of_the_failed_tasks() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        sqlx::raw_sql("DROP INDEX transactional_outbox_failed_idx")
            .execute(&database.pool)
            .await
            .unwrap();
        let missing = probe(&database.pool, &JOURNAL_TABLES).await.unwrap_err();
        assert!(
            matches!(
                missing,
                PostgresOpenError::Schema {
                    table: "transactional_outbox",
                    source: sqlx::Error::Configuration(_)
                }
            ),
            "{missing:?}"
        );
        assert!(
            missing.to_string().ends_with(
                "no index on (task_type, task_version, finished_at DESC) where status = 'failed' \
                     and failure_cause <> 'handler_failure'"
            ),
            "{missing}"
        );
        assert_eq!(missing.cause(), FailureCause::Configuration);
        database.close().await;
    }

    /// The index of the failed tasks is found by its columns, their order and direction and its condition: any name; nothing
    /// that only looks like it is accepted: other columns, another order, the last column ascending or with nulls last,
    /// fewer or more columns, an included column, an expression, no condition or another one, a collation other than the
    /// column's, an index that is not valid.
    #[tokio::test]
    async fn the_index_of_the_failed_tasks_is_found_by_its_columns_and_condition_and_nothing_else_stands_in_for_it() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        let pool = &database.pool;
        sqlx::raw_sql("DROP INDEX transactional_outbox_failed_idx")
            .execute(pool)
            .await
            .unwrap();
        let cases = [
            (
                "(task_type, task_version, finished_at DESC) WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                true,
            ),
            (
                "(task_type, task_version, created_at DESC) WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            (
                "(task_version, task_type, finished_at DESC) WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            (
                "(task_type, task_version, finished_at) WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            (
                "(task_type, task_version, finished_at DESC NULLS LAST) \
                 WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            (
                "(task_type, task_version) WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            (
                "(task_type, task_version, finished_at DESC, id) WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            (
                "(task_type, task_version, finished_at DESC) INCLUDE (id) \
                 WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            (
                "(task_type, task_version, (attempts + 0) DESC) WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            ("(task_type, task_version, finished_at DESC)", false),
            ("(task_type, task_version, finished_at DESC) WHERE status = 'pending'", false),
            (
                "(task_type, task_version, finished_at DESC) \
                 WHERE status = 'failed' AND failure_cause <> 'handler_failure' AND attempts > 0",
                false,
            ),
            (
                "(task_type COLLATE \"C\", task_version, finished_at DESC) \
                 WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
                false,
            ),
            // The condition of the index before the cause: the index holds the tasks the statement does not read.
            ("(task_type, task_version, finished_at DESC) WHERE status = 'failed'", false),
            (
                "(task_type, task_version, finished_at DESC) WHERE status = 'failed' AND failure_cause <> 'unreadable_task'",
                false,
            ),
            (
                "(task_type, task_version, finished_at DESC) WHERE status = 'failed' AND failure_cause = 'handler_failure'",
                false,
            ),
        ];
        for (definition, found) in cases {
            sqlx::raw_sql(&format!("CREATE INDEX v ON transactional_outbox {definition}"))
                .execute(pool)
                .await
                .unwrap();
            let result = failed_index(pool).await;
            if found {
                result.unwrap_or_else(|error| panic!("{definition}: {error}"));
            } else {
                let error = result.expect_err(definition);
                assert!(
                    matches!(
                        error,
                        PostgresOpenError::Schema {
                            table: "transactional_outbox",
                            ..
                        }
                    ),
                    "{definition}: {error:?}"
                );
                assert!(error.to_string().ends_with(FAILED_INDEX), "{definition}: {error}");
                assert_eq!(error.cause(), FailureCause::Configuration, "{definition}");
            }
            sqlx::raw_sql("DROP INDEX v").execute(pool).await.unwrap();
        }
        // The right definition, but an index the database does not use (a failed build leaves one so).
        sqlx::raw_sql(
            "CREATE INDEX v ON transactional_outbox (task_type, task_version, finished_at DESC) \
             WHERE status = 'failed' AND failure_cause <> 'handler_failure'",
        )
        .execute(pool)
        .await
        .unwrap();
        failed_index(pool).await.unwrap();
        sqlx::raw_sql("UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'v'::regclass")
            .execute(pool)
            .await
            .unwrap();
        failed_index(pool).await.unwrap_err();
        database.close().await;
    }

    /// A pool that does not connect is named in the text the process writes; the main pool is PostgreSQL itself.
    #[test]
    fn a_pool_that_does_not_connect_is_named_in_its_text() {
        let text = |pool| {
            PostgresOpenError::Pool {
                pool,
                source: sqlx::Error::PoolTimedOut,
            }
            .to_string()
        };
        let timed_out = "pool timed out while waiting for an open connection";
        assert_eq!(text(MAIN_POOL), format!("cannot connect to PostgreSQL: {timed_out}"));
        assert_eq!(
            text(HISTORY_POOL),
            format!("cannot connect the history pool to PostgreSQL: {timed_out}")
        );
        assert_eq!(
            text(PROJECTION_POOL),
            format!("cannot connect the projection pool to PostgreSQL: {timed_out}")
        );
    }
}

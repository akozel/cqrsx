//! Opening the pools of a framework over PostgreSQL and asking the database for the tables the stores need, with the error of
//! both.

use super::{HISTORY_POOL, MAIN_POOL, PROJECTION_POOL, PostgresPools, settings::DATABASE_URL};
use crate::{process::FailureCause, settings::Settings, stores::ProjectionStoreKind};
use sqlx::{PgConnection, PgPool, postgres::PgConnectOptions};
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
         created_at, available_at, finished_at, attempts, max_attempts, last_error, owner, lease_token, lease_until",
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

/// Asks the database at start for every table of `tables` with its columns, reading no row: a schema not applied, a
/// table of a view not created or a column missing fails the build ([`PostgresOpenError::Schema`]) instead of every command,
/// task and processor after the start. Of `events` it asks also for the unique index over a command of an aggregate.
pub(super) async fn probe(pool: &PgPool, tables: &[(&'static str, &'static str)]) -> Result<(), PostgresOpenError> {
    // One connection for every table: a pool gives a connection back in the background, so a query per acquire could
    // open more connections than the plan's one.
    let mut connection = pool
        .acquire()
        .await
        .map_err(|source| PostgresOpenError::Pool { pool: MAIN_POOL, source })?;
    for &(table, columns) in tables {
        sqlx::raw_sql(&format!("SELECT {columns} FROM {table} LIMIT 0"))
            .execute(&mut *connection)
            .await
            .map_err(|source| PostgresOpenError::Schema { table, source })?;
        if table == "events" {
            probe_command_key(&mut connection).await?;
        }
    }
    Ok(())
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

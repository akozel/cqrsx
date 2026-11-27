//! Opening the pools of a framework over PostgreSQL and asking the database for the tables the stores need, with the error of
//! both.

use super::{HISTORY_POOL, MAIN_POOL, PROJECTION_POOL, PostgresPools, settings::DATABASE_URL};
use crate::{process::FailureCause, settings::Settings, stores::ProjectionStoreKind};
use sqlx::{PgPool, postgres::PgConnectOptions};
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
        "aggregate_type, aggregate_id, sequence, event_type, event_version, payload, metadata, tx",
    ),
    ("snapshots", "aggregate_type, aggregate_id, last_sequence, revision, payload"),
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

/// Asks the database at start for every table of `tables` with its columns, reading no row: a schema not applied, a
/// table of a view not created or a column missing fails the build ([`PostgresOpenError::Schema`]) instead of every command,
/// task and processor after the start.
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

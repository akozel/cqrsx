//! The framework over PostgreSQL (feature `event-store-postgres`): [`Postgres`] is the store of the journal, the snapshots,
//! the outbox and the task queue (`Builder::event_store`) and, with the feature `projections-postgres`, may hold the
//! views and their checkpoints too (`Builder::projections`). Its settings are the three pools of [`PostgresSettings`],
//! opened as their [`PoolPlan`] says when the framework is built: one connection each, an unreachable database fails the
//! build.
//!
//! The module also holds the stores themselves: the event repository with snapshots and the feed
//! ([`event_repository`]), atomic publication of events and tasks through the outbox ([`outbox`]), the task queue
//! ([`task_queue`]), the pools ([`pool`]) and, with `projections-postgres`, the checkpoints of the projection processors
//! ([`checkpoint_store`]) and the view repository ([`view_repository`]), with the canonical SQL of their tables.
//!
//! The core knows none of it: the stores implement its ports (`cqrsx::journal::repository::EventRepository`,
//! `cqrsx::worker::queue::TaskQueue`, ...), and the builder assembles them (`event_store(Postgres)`,
//! `projections(Postgres)`). Where a driver error becomes an error of the core, it is wrapped in
//! `cqrsx::diagnostics::StorageFailure`, so that the core's logs carry its category and SQLSTATE; the message of the
//! driver is never logged.
//!
//! Nothing here creates a table. The schemas are applied before the stores are used, in the order of their numbers:
//! `sql/001-event-store.sql` (the journal and the snapshots), `sql/002-transactional-outbox.sql` (the outbox and the
//! task queue) and `sql/003-projection-checkpoints.sql` (the checkpoints and the requested rebuild keys). Each is
//! idempotent (`CREATE … IF NOT EXISTS`), so a deployment runs them at every start with `psql -f`, as an init script
//! of the database container, or from code through the same texts in [`EVENT_STORE_SCHEMA`],
//! [`TRANSACTIONAL_OUTBOX_SCHEMA`] and `PROJECTION_CHECKPOINTS_SCHEMA` (`sqlx::raw_sql(EVENT_STORE_SCHEMA)`). A view
//! kept in PostgreSQL has a table of its own, created by the application in the shape
//! `PostgresViewRepository::new` gives. A framework that opens its pools asks the database for these tables with their
//! columns before it starts ([`BuildError::Schema`]). `sql/requeue-failed-outbox.sql` ([`REQUEUE_FAILED_OUTBOX_TASK`]) is an
//! operator's statement, not a schema: it returns one failed task to the queue.
//!
//! Derived in part from `postgres-es` 0.5.0 (Apache-2.0), copyright 2023 Serverless Technology Consulting, LLC; the
//! text of the license is in `cqrsx-framework/licenses/`, the notice in `doc/components.md#upstream-attribution`.
#[cfg(feature = "projections-postgres")]
pub mod checkpoint_store;
mod error;
pub mod event_repository;
pub mod outbox;
pub mod pool;
mod storage_failure;
pub mod task_queue;
#[cfg(feature = "projections-postgres")]
pub mod view_repository;

use self::{
    event_repository::PostgresEventRepository,
    pool::{ConnectionPingPolicy, DEFAULT_IDLE_PING_AFTER, DEFAULT_MAX_CONNECTIONS, StatementTimeout, connect_pool_with},
};
use crate::{
    build::BuildError,
    settings::{Settings, SettingsError, duration_text, redacted, variables::VariableReader},
};
use sqlx::{
    PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use std::{collections::BTreeMap, fmt, num::NonZeroU32, sync::Arc, time::Duration};

/// The journal, the snapshots, the outbox and the task queue in PostgreSQL (`Builder::event_store`), or the views and
/// their checkpoints (`Builder::projections`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Postgres;

/// Canonical PostgreSQL event-store schema used by this runtime.
pub const EVENT_STORE_SCHEMA: &str = include_str!("../sql/001-event-store.sql");

/// Canonical PostgreSQL transactional-outbox schema used by this runtime.
pub const TRANSACTIONAL_OUTBOX_SCHEMA: &str = include_str!("../sql/002-transactional-outbox.sql");

/// Canonical PostgreSQL schema of the projection checkpoints and the requested rebuild keys (feature
/// `projections-postgres`).
#[cfg(feature = "projections-postgres")]
pub const PROJECTION_CHECKPOINTS_SCHEMA: &str = include_str!("../sql/003-projection-checkpoints.sql");

/// Operational statement for explicitly requeuing one failed task.
pub const REQUEUE_FAILED_OUTBOX_TASK: &str = include_str!("../sql/requeue-failed-outbox.sql");

/// The three pools of a framework over PostgreSQL, opened by the framework as the settings plan them, or by the application
/// (`Builder::postgres_pools`).
#[derive(Clone, Debug)]
pub struct PostgresPools {
    /// Commands, the task queue, the checkpoints and the views in PostgreSQL, the count of a lag: short statements under
    /// the statement timeout.
    pub main: PgPool,
    /// Whole-history reads: verify, the size of the journal, the history of one aggregate (feature `operation-utils`).
    pub history: PgPool,
    /// The processors' reads of the journal, apart from the commands' connections.
    pub projection: PgPool,
}

impl PostgresPools {
    /// The journal's readers of a view: its feed on the projection pool, its whole histories on the history pool and
    /// its lag counter on the main pool.
    #[cfg_attr(
        not(any(feature = "test-utils", feature = "projections-postgres", feature = "projections-mongodb")),
        expect(dead_code, reason = "only a view store reads the journal for a view")
    )]
    pub(crate) fn view_readers(&self) -> (Arc<PostgresEventRepository>, PostgresEventRepository, PostgresEventRepository) {
        (
            Arc::new(PostgresEventRepository::new(self.projection.clone())),
            PostgresEventRepository::new(self.history.clone()),
            PostgresEventRepository::new(self.main.clone()),
        )
    }
}

/// Opens the pools the settings plan, over the database of the settings, in the order main, projection, history: each
/// opens one connection, so an unreachable database fails here.
pub(crate) async fn open(settings: &Settings) -> Result<PostgresPools, BuildError> {
    let postgres = settings.postgres();
    let plan = postgres.pool_plan(settings.application_name());
    let connection = postgres
        .url()
        .parse::<PgConnectOptions>()
        .map_err(|source| BuildError::DatabaseUrl {
            variable: settings.variable(DATABASE_URL),
            source,
        })?
        .application_name(&plan.application_name);
    let main = plan.main.connect(connection.clone()).await.map_err(BuildError::MainPool)?;
    let projection = plan
        .projection
        .connect(connection.clone())
        .await
        .map_err(BuildError::ProjectionPool)?;
    let history = plan.history.connect(connection).await.map_err(BuildError::HistoryPool)?;
    Ok(PostgresPools {
        main,
        history,
        projection,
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
/// table of a view not created or a column missing fails the build ([`BuildError::Schema`]) instead of every command,
/// task and processor after the start.
pub(crate) async fn probe(pool: &PgPool, tables: &[(&'static str, &'static str)]) -> Result<(), BuildError> {
    // One connection for every table: a pool gives a connection back in the background, so a query per acquire could
    // open more connections than the plan's one.
    let mut connection = pool.acquire().await.map_err(BuildError::MainPool)?;
    for &(table, columns) in tables {
        sqlx::raw_sql(&format!("SELECT {columns} FROM {table} LIMIT 0"))
            .execute(&mut *connection)
            .await
            .map_err(|source| BuildError::Schema { table, source })?;
    }
    Ok(())
}

/// The database the framework connects to.
pub const DEFAULT_DATABASE_URL: &str = "postgresql://cqrsx:cqrsx@localhost:5433/cqrsx";
/// Connections of the history pool: whole-history reads are rare.
pub const DEFAULT_HISTORY_POOL_SIZE: NonZeroU32 = NonZeroU32::new(1).unwrap();
/// Connections of the projection pool: the processors' pages and rebuilds.
pub const DEFAULT_PROJECTION_POOL_SIZE: NonZeroU32 = NonZeroU32::new(4).unwrap();
/// How long the history pool keeps an idle connection: it keeps none at least, it is for rare reads.
pub const HISTORY_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

const DATABASE_URL: &str = "DATABASE_URL";
const DATABASE_MAIN_POOL_SIZE: &str = "DATABASE_MAIN_POOL_SIZE";
const DATABASE_STATEMENT_TIMEOUT_MS: &str = "DATABASE_STATEMENT_TIMEOUT_MS";
const DATABASE_HISTORY_POOL_SIZE: &str = "DATABASE_HISTORY_POOL_SIZE";
const DATABASE_PROJECTION_POOL_SIZE: &str = "DATABASE_PROJECTION_POOL_SIZE";

/// The variables of the pools, by their names after the prefix.
pub(crate) const VARIABLES: [&str; 5] = [
    DATABASE_URL,
    DATABASE_MAIN_POOL_SIZE,
    DATABASE_STATEMENT_TIMEOUT_MS,
    DATABASE_HISTORY_POOL_SIZE,
    DATABASE_PROJECTION_POOL_SIZE,
];

/// The pools of a framework over PostgreSQL, all over one database: the main pool (commands, the task queue, the
/// checkpoints and the views in PostgreSQL, the count of a lag) under a statement timeout; the projection pool (the
/// processors' reads of the journal) under the same timeout but apart from the commands' connections; the history pool
/// (verify, the size of the journal, the history of one aggregate: feature `operation-utils`) without one.
#[derive(Clone, PartialEq, Eq)]
pub struct PostgresSettings {
    url: String,
    main_pool_size: NonZeroU32,
    statement_timeout: StatementTimeout,
    history_pool_size: NonZeroU32,
    projection_pool_size: NonZeroU32,
}

// By hand: the URL holds a password, which a log line must not carry.
impl fmt::Debug for PostgresSettings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresSettings")
            .field("url", &redacted(&self.url))
            .field("main_pool_size", &self.main_pool_size)
            .field("statement_timeout", &self.statement_timeout)
            .field("history_pool_size", &self.history_pool_size)
            .field("projection_pool_size", &self.projection_pool_size)
            .finish()
    }
}

impl Default for PostgresSettings {
    fn default() -> Self {
        Self {
            url: DEFAULT_DATABASE_URL.to_owned(),
            main_pool_size: DEFAULT_MAX_CONNECTIONS,
            statement_timeout: StatementTimeout::Default,
            history_pool_size: DEFAULT_HISTORY_POOL_SIZE,
            projection_pool_size: DEFAULT_PROJECTION_POOL_SIZE,
        }
    }
}

impl PostgresSettings {
    /// The pools of the database `url`; a custom statement timeout is 1 ms to `i32::MAX` ms.
    pub fn try_new(
        url: impl Into<String>,
        main_pool_size: NonZeroU32,
        statement_timeout: StatementTimeout,
        history_pool_size: NonZeroU32,
        projection_pool_size: NonZeroU32,
    ) -> Result<Self, SettingsError> {
        if let StatementTimeout::Custom(timeout) = statement_timeout
            && !(1..=i32::MAX as u128).contains(&timeout.as_millis())
        {
            return Err(VariableReader::without_variables().invalid(DATABASE_STATEMENT_TIMEOUT_MS, OUT_OF_RANGE));
        }
        Ok(Self {
            url: url.into(),
            main_pool_size,
            statement_timeout,
            history_pool_size,
            projection_pool_size,
        })
    }

    pub fn url(&self) -> &str {
        &self.url
    }

    /// Connections of the main pool.
    pub fn main_pool_size(&self) -> NonZeroU32 {
        self.main_pool_size
    }

    /// The cap of every statement of the main and the projection pool.
    pub fn statement_timeout(&self) -> StatementTimeout {
        self.statement_timeout
    }

    pub fn history_pool_size(&self) -> NonZeroU32 {
        self.history_pool_size
    }

    pub fn projection_pool_size(&self) -> NonZeroU32 {
        self.projection_pool_size
    }

    /// The pools as they are opened, under the connections' name `application_name`: the sizes and the timeout of
    /// these settings, a ping only after 100 ms idle, and a history pool without a cap that keeps no idle connection
    /// longer than 30 s.
    pub fn pool_plan(&self, application_name: &str) -> PoolPlan {
        let ping = ConnectionPingPolicy::Idle(DEFAULT_IDLE_PING_AFTER);
        let capped = |max_connections| PoolSpec {
            max_connections,
            min_connections: None,
            idle_timeout: None,
            ping,
            statement_timeout: self.statement_timeout,
        };
        PoolPlan {
            application_name: application_name.to_owned(),
            main: capped(self.main_pool_size),
            projection: capped(self.projection_pool_size),
            history: PoolSpec {
                max_connections: self.history_pool_size,
                min_connections: Some(0),
                idle_timeout: Some(HISTORY_IDLE_TIMEOUT),
                ping,
                statement_timeout: StatementTimeout::Unlimited,
            },
        }
    }

    pub(crate) fn read(read: &VariableReader) -> Result<Self, SettingsError> {
        let main_pool_size = read.value(DATABASE_MAIN_POOL_SIZE, DEFAULT_MAX_CONNECTIONS)?;
        let history_pool_size = read.value(DATABASE_HISTORY_POOL_SIZE, DEFAULT_HISTORY_POOL_SIZE)?;
        let projection_pool_size = read.value(DATABASE_PROJECTION_POOL_SIZE, DEFAULT_PROJECTION_POOL_SIZE)?;
        let statement_timeout = checked_timeout(read, read.text(DATABASE_STATEMENT_TIMEOUT_MS))?;
        Ok(Self {
            url: read.text(DATABASE_URL).unwrap_or_else(|| DEFAULT_DATABASE_URL.to_owned()),
            main_pool_size,
            statement_timeout,
            history_pool_size,
            projection_pool_size,
        })
    }

    /// The variables of these settings and the plan of the pools, in the order described.
    pub(crate) fn entries(&self, name: &dyn Fn(&str) -> String, application_name: &str) -> Vec<(String, String)> {
        let mut entries = vec![
            (name(DATABASE_URL), redacted(&self.url)),
            (name(DATABASE_MAIN_POOL_SIZE), self.main_pool_size.to_string()),
            (name(DATABASE_STATEMENT_TIMEOUT_MS), self.statement_timeout.to_string()),
            (name(DATABASE_HISTORY_POOL_SIZE), self.history_pool_size.to_string()),
            (name(DATABASE_PROJECTION_POOL_SIZE), self.projection_pool_size.to_string()),
        ];
        entries.extend(self.pool_plan(application_name).entries());
        entries
    }
}

const OUT_OF_RANGE: &str = "must be 0 (no cap) or 1..=2147483647 milliseconds";

/// Unset = `StatementTimeout::Default`, `0` = `Unlimited`, any other number of milliseconds = `Custom`.
fn checked_timeout(read: &VariableReader, value: Option<String>) -> Result<StatementTimeout, SettingsError> {
    match value.map(|value| value.parse::<u32>()) {
        None => Ok(StatementTimeout::Default),
        Some(Ok(0)) => Ok(StatementTimeout::Unlimited),
        Some(Ok(millis)) if millis <= i32::MAX as u32 => Ok(StatementTimeout::Custom(Duration::from_millis(millis.into()))),
        Some(_) => Err(read.invalid(DATABASE_STATEMENT_TIMEOUT_MS, OUT_OF_RANGE)),
    }
}

/// How the framework connects one PostgreSQL pool: what it sets; everything else is SQLx's default.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolSpec {
    pub max_connections: NonZeroU32,
    /// `None` keeps SQLx's minimum (none).
    pub min_connections: Option<u32>,
    /// `None` keeps SQLx's idle timeout (10 minutes).
    pub idle_timeout: Option<Duration>,
    pub ping: ConnectionPingPolicy,
    pub statement_timeout: StatementTimeout,
}

impl PoolSpec {
    /// SQLx's pool options with what this plan sets on top of its defaults.
    pub fn options(&self) -> PgPoolOptions {
        let mut options = PgPoolOptions::new().max_connections(self.max_connections.get());
        if let Some(min_connections) = self.min_connections {
            options = options.min_connections(min_connections);
        }
        if let Some(idle_timeout) = self.idle_timeout {
            options = options.idle_timeout(idle_timeout);
        }
        options
    }

    /// Opens the pool: one connection at once, so an unreachable database fails here.
    pub(crate) async fn connect(&self, connection: PgConnectOptions) -> Result<PgPool, sqlx::Error> {
        connect_pool_with(connection, self.options(), self.ping, self.statement_timeout).await
    }

    /// The pool as it is opened: SQLx's options read back, the ping policy and the statement timeout.
    fn entries(&self, name: &str) -> Vec<(String, String)> {
        let options = self.options();
        let optional = |duration: Option<Duration>| duration.map_or_else(|| "none".to_owned(), duration_text);
        let ping = match self.ping {
            ConnectionPingPolicy::Default => "always".to_owned(),
            ConnectionPingPolicy::Idle(after) => format!("idle {}", duration_text(after)),
        };
        [
            ("acquire_timeout", duration_text(options.get_acquire_timeout())),
            ("idle_timeout", optional(options.get_idle_timeout())),
            ("max_connections", options.get_max_connections().to_string()),
            ("max_lifetime", optional(options.get_max_lifetime())),
            ("min_connections", options.get_min_connections().to_string()),
            ("ping", ping),
            ("statement_timeout", self.statement_timeout.to_string()),
        ]
        .into_iter()
        .map(|(field, value)| (format!("postgres.{name}.{field}"), value))
        .collect()
    }
}

/// The three pools of a framework over PostgreSQL, over the same address.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PoolPlan {
    /// PostgreSQL's `application_name` of every connection.
    pub application_name: String,
    /// Commands, the task queue, the checkpoints: short static statements, each under the statement timeout.
    pub main: PoolSpec,
    /// The projection processors' reads of the journal, under the main pool's statement timeout but apart from the
    /// commands' connections.
    pub projection: PoolSpec,
    /// Whole-history reads: no statement timeout, and no connection kept while none of them runs.
    pub history: PoolSpec,
}

impl PoolPlan {
    /// Every pool as `postgres.<pool>.<field>` and the application name, by key.
    pub fn description(&self) -> BTreeMap<String, String> {
        self.entries().into_iter().collect()
    }

    /// What [`description`](Self::description) holds, in the order described.
    pub(crate) fn entries(&self) -> Vec<(String, String)> {
        let mut entries = vec![("postgres.application_name".to_owned(), self.application_name.clone())];
        entries.extend(self.main.entries("main"));
        entries.extend(self.projection.entries("projection"));
        entries.extend(self.history.entries("history"));
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::settings::{Defaults, Settings};
    use std::{collections::HashMap, num::NonZeroUsize};

    #[test]
    fn the_settings_print_and_describe_their_url_without_the_password() {
        let settings = PostgresSettings::try_new(
            "postgresql://cqrsx:s3cret@localhost:5433/cqrsx",
            DEFAULT_MAX_CONNECTIONS,
            StatementTimeout::Default,
            DEFAULT_HISTORY_POOL_SIZE,
            DEFAULT_PROJECTION_POOL_SIZE,
        )
        .unwrap();
        let printed = format!("{settings:?}");
        assert!(
            !printed.contains("s3cret") && printed.contains("cqrsx:***@localhost"),
            "{printed}"
        );
        let entries = settings.entries(&|name| name.to_owned(), "cqrsx");
        assert_eq!(entries[0].1, "postgresql://cqrsx:***@localhost:5433/cqrsx");
        assert_eq!(settings.url(), "postgresql://cqrsx:s3cret@localhost:5433/cqrsx");
    }

    /// The table of the halls, in the shape `PostgresViewRepository` reads.
    #[cfg(feature = "projections-postgres")]
    const HALLS_TABLE: &str = "CREATE TABLE halls (view_id TEXT COLLATE \"C\" PRIMARY KEY, revision BIGINT, \
                               last_sequence BIGINT NOT NULL DEFAULT 0, payload JSON NOT NULL)";

    /// A database on a container with every schema of the framework, for a build that asks it for its tables.
    async fn journal_database() -> cqrsx_fixtures::postgres::Postgres {
        let mut schemas = vec![EVENT_STORE_SCHEMA, TRANSACTIONAL_OUTBOX_SCHEMA];
        #[cfg(feature = "projections-postgres")]
        schemas.push(PROJECTION_CHECKPOINTS_SCHEMA);
        cqrsx_fixtures::postgres::Postgres::start(
            |options| PgPoolOptions::new().max_connections(2).connect_with(options),
            &schemas,
        )
        .await
    }

    /// `value` as the variable of the statement timeout under the prefix `ENCORE` (`None`: absent; blank counts as a
    /// value here, as the configuration's parser saw it).
    fn statement_timeout(value: Option<String>) -> Result<StatementTimeout, SettingsError> {
        let lookup = |_: &str| None;
        checked_timeout(&VariableReader::over("ENCORE", &lookup, &Defaults::LIBRARY), value)
    }

    fn settings(pairs: &[(&str, &str)]) -> Result<Settings, SettingsError> {
        let pairs: HashMap<String, String> = pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        Settings::from_lookup("ENCORE", |name| pairs.get(name).cloned(), &Defaults::LIBRARY)
    }

    #[test]
    fn statement_timeout_reads_unset_as_default_zero_as_unlimited_and_milliseconds_as_custom() {
        assert_eq!(statement_timeout(None).unwrap(), StatementTimeout::Default);
        assert_eq!(statement_timeout(Some("0".into())).unwrap(), StatementTimeout::Unlimited);
        assert_eq!(
            statement_timeout(Some("2500".into())).unwrap(),
            StatementTimeout::Custom(Duration::from_millis(2500))
        );
        for invalid in ["-1", "x", "2147483648", ""] {
            let error = statement_timeout(Some(invalid.into())).unwrap_err();
            assert!(
                error.to_string().contains("ENCORE_DATABASE_STATEMENT_TIMEOUT_MS"),
                "{invalid}"
            );
        }
    }

    #[test]
    fn the_pool_size_defaults_to_ten_and_rejects_zero() {
        assert_eq!(settings(&[]).unwrap().postgres().main_pool_size().get(), 10);
        let error = settings(&[("ENCORE_DATABASE_MAIN_POOL_SIZE", "0")]).unwrap_err();
        assert!(error.to_string().contains("ENCORE_DATABASE_MAIN_POOL_SIZE"), "{error}");
    }

    #[test]
    fn the_pool_plan_takes_the_sizes_and_the_timeout_of_the_configuration() {
        let config = PostgresSettings::try_new(
            "postgresql://localhost/test",
            NonZeroU32::new(7).unwrap(),
            StatementTimeout::Custom(Duration::from_millis(2500)),
            NonZeroU32::new(2).unwrap(),
            NonZeroU32::new(3).unwrap(),
        )
        .unwrap();
        let plan = config.pool_plan("encore-backend");
        let ping = ConnectionPingPolicy::Idle(Duration::from_millis(100));
        let capped = |size| PoolSpec {
            max_connections: NonZeroU32::new(size).unwrap(),
            min_connections: None,
            idle_timeout: None,
            ping,
            statement_timeout: StatementTimeout::Custom(Duration::from_millis(2500)),
        };
        assert_eq!((plan.main, plan.projection), (capped(7), capped(3)));
        assert_eq!(
            plan.history,
            PoolSpec {
                max_connections: NonZeroU32::new(2).unwrap(),
                min_connections: Some(0),
                idle_timeout: Some(Duration::from_secs(30)),
                ping,
                statement_timeout: StatementTimeout::Unlimited,
            }
        );
        assert_eq!(plan.application_name, "encore-backend");
        let (main, history) = (plan.main.options(), plan.history.options());
        assert_eq!(
            (
                main.get_max_connections(),
                main.get_min_connections(),
                main.get_idle_timeout()
            ),
            (7, 0, Some(Duration::from_secs(600))),
            "SQLx's minimum and idle timeout where the plan sets none"
        );
        assert_eq!(
            (
                history.get_max_connections(),
                history.get_min_connections(),
                history.get_idle_timeout()
            ),
            (2, 0, Some(Duration::from_secs(30)))
        );
        let described = plan.description();
        for (key, value) in [
            ("postgres.main.statement_timeout", "2500 ms"),
            ("postgres.history.statement_timeout", "unlimited"),
            ("postgres.projection.ping", "idle 100 ms"),
        ] {
            assert_eq!(described.get(key).map(String::as_str), Some(value), "{key} in {described:?}");
        }
        let always = PoolSpec {
            ping: ConnectionPingPolicy::Default,
            ..plan.main
        };
        let ping = always
            .entries("main")
            .into_iter()
            .find(|(key, _)| key == "postgres.main.ping");
        assert_eq!(ping.map(|(_, value)| value).as_deref(), Some("always"));
    }

    #[test]
    fn checked_postgres_settings_refuse_a_timeout_postgresql_cannot_hold() {
        let one = NonZeroU32::new(1).unwrap();
        let refused = PostgresSettings::try_new("u", one, StatementTimeout::Custom(Duration::ZERO), one, one).unwrap_err();
        assert_eq!(
            refused.to_string(),
            "DATABASE_STATEMENT_TIMEOUT_MS: must be 0 (no cap) or 1..=2147483647 milliseconds"
        );
        let unlimited = PostgresSettings::try_new("u", one, StatementTimeout::Unlimited, one, one).unwrap();
        assert_eq!(
            (unlimited.url(), unlimited.statement_timeout(), unlimited.history_pool_size()),
            ("u", StatementTimeout::Unlimited, one)
        );
        assert_eq!(
            PostgresSettings::default().projection_pool_size(),
            DEFAULT_PROJECTION_POOL_SIZE
        );
    }

    /// G-01, G-05, G-07: the executor of an aggregate over PostgreSQL is the core of the settings, as in memory.
    /// An executor over PostgreSQL is the command executor over the outbox repository: it prints its attempt, and
    /// a store that does not answer is `Unavailable` and heard as such by its observer.
    #[tokio::test]
    async fn an_executor_over_postgres_prints_its_attempt_and_reports_an_unreachable_store_to_its_observer() {
        use crate::postgres::outbox::PostgresEventRepositoryWithOutbox;
        use crate::test_support::{Book, Show};
        use cqrsx::{
            command::{
                CommandError,
                executor::StoreCommandExecutor,
                locks::LockLimits,
                observer::{CommandObserver, CommandReport, Outcome},
                retry::AggregateConflictRetryPolicy,
            },
            journal::store::EventSourcedStore,
        };
        use std::sync::{Arc, Mutex};
        /// Notes the outcome of every command.
        #[derive(Default)]
        struct Heard(Mutex<Vec<&'static str>>);
        impl CommandObserver<Show> for Heard {
            fn observe(&self, report: &CommandReport<'_, Show>) {
                self.0.lock().unwrap().push(match report.outcome {
                    Outcome::Unavailable => "unavailable",
                    Outcome::Accepted { .. } | Outcome::Rejected(_) | Outcome::Conflict => "ran",
                });
            }
        }
        // Nobody listens on port 1: the first acquire fails at once.
        let pool = PgPoolOptions::new()
            .acquire_timeout(Duration::from_millis(100))
            .connect_lazy("postgres://nobody@127.0.0.1:1/none")
            .unwrap();
        let store = EventSourcedStore::new(PostgresEventRepositoryWithOutbox::new(pool)).with_snapshots(NonZeroUsize::MIN);
        let heard = Arc::new(Heard::default());
        let executor =
            StoreCommandExecutor::<Show, _>::new(store, (), AggregateConflictRetryPolicy::default(), LockLimits::default())
                .with_commit_wakeup(cqrsx::journal::wakeup::CommitWakeup::new())
                .with_observer(heard.clone());
        let printed = format!("{executor:?}");
        assert!(
            printed.starts_with(
                r#"StoreCommandExecutor { attempt: CommandAttempt { aggregate_type: "show", task_planner: false, .. }"#
            ),
            "{printed}"
        );
        assert!(
            printed.contains("commit_wakeup: true") && printed.contains("observer: true"),
            "{printed}"
        );
        let book = Book {
            seat: "A1".into(),
            fan: "fox".into(),
        };
        assert_eq!(
            executor.execute(&"show".into(), book).await.map(|report| report.events.len()),
            Err(CommandError::Unavailable)
        );
        assert_eq!(*heard.0.lock().unwrap(), ["unavailable"]);
    }

    /// The probe asks for the columns of the canonical schemas, no more and no fewer; a table missing or lacking a
    /// column fails it as the configuration.
    #[tokio::test]
    async fn the_probe_holds_to_the_canonical_schemas_and_refuses_what_is_missing() {
        use crate::process::FailureCause;
        let database = journal_database().await;
        let mut tables = JOURNAL_TABLES.to_vec();
        #[cfg(feature = "projections-postgres")]
        tables.extend(CHECKPOINT_TABLES);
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
            assert!(matches!(missing, BuildError::Schema { table: "halls", .. }), "{missing:?}");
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

    #[tokio::test]
    async fn a_framework_without_a_store_of_the_views_installs_no_view() {
        use crate::{
            Cqrsx,
            build::BuildError,
            test_support::{Hall, Show},
        };
        let lazy = || {
            PgPoolOptions::new()
                .acquire_timeout(Duration::from_millis(200))
                .connect_lazy_with("postgresql://shop@127.0.0.1:1/shop".parse().unwrap())
        };
        let pools = PostgresPools {
            main: lazy(),
            history: lazy(),
            projection: lazy(),
        };
        let mut cqrsx = Cqrsx::with_settings(Settings::default())
            .event_store(Postgres)
            .postgres_pools(pools)
            .build()
            .await
            .unwrap();
        assert!(matches!(
            cqrsx.install_view::<Hall, Show>(),
            Err(BuildError::ViewsWithoutStore)
        ));
    }

    #[tokio::test]
    async fn the_executors_over_postgres_take_the_settings_of_the_framework() {
        use crate::{
            Cqrsx,
            memory::InMemory,
            stores::{Executor, Journal},
            test_support::*,
        };
        use cqrsx::{
            command::{locks::LockLimits, retry::AggregateConflictRetryPolicy},
            projection::processor::config::ProcessorConfig,
            worker::runtime::config::TaskRuntimeConfig,
        };
        let lazy = || {
            PgPoolOptions::new()
                .acquire_timeout(Duration::from_millis(200))
                .connect_lazy_with("postgresql://shop@127.0.0.1:1/shop".parse().unwrap())
        };
        let limits = LockLimits::try_new(Duration::from_millis(500), 7).unwrap();
        let retry = AggregateConflictRetryPolicy::try_new(5, Duration::from_millis(1), Duration::from_millis(2), 0.0).unwrap();
        let settings = Settings::try_new(
            NonZeroUsize::new(3).unwrap(),
            limits,
            ProcessorConfig::default(),
            TaskRuntimeConfig::default(),
        )
        .unwrap()
        .with_conflict_retry(retry);
        let pools = PostgresPools {
            main: lazy(),
            history: lazy(),
            projection: lazy(),
        };
        let cqrsx = Cqrsx::with_settings(settings)
            .event_store(Postgres)
            .projections(InMemory)
            .postgres_pools(pools)
            .module(shows)
            .build()
            .await
            .unwrap();
        let Some(Executor::Postgres(executor)) = cqrsx.executor_of::<Show>() else {
            panic!("the executor of a framework over PostgreSQL is PostgreSQL's");
        };
        let printed = format!("{executor:?}");
        assert!(
            printed.contains(&format!("retry_policy: {retry:?}, lock_limits: {limits:?}")),
            "{printed}"
        );
        assert!(
            matches!(&cqrsx.journal, Journal::Postgres { .. }),
            "the journal of a framework over PostgreSQL is PostgreSQL's"
        );
        let store = format!("{:?}", executor.store());
        assert!(store.contains("snapshot_policy: Every(3)"), "{store}");
        #[cfg(feature = "operation-utils")]
        assert!(
            cqrsx.history::<Show>(&"s-1".into()).await.is_err(),
            "nobody listens on the history pool"
        );
        assert!(cqrsx.documents::<Hall, Show>().is_some(), "the views in memory");
        assert!(
            cqrsx.journal().is_none() && cqrsx.outbox().is_none(),
            "the journal and the outbox are in PostgreSQL"
        );
        assert!(cqrsx.checkpoints().is_some(), "the views and their checkpoints in memory");
        #[cfg(feature = "projections-postgres")]
        {
            let pools = PostgresPools {
                main: lazy(),
                history: lazy(),
                projection: lazy(),
            };
            let durable = Cqrsx::with_settings(Settings::default())
                .event_store(Postgres)
                .projections(Postgres)
                .postgres_pools(pools)
                .module(shows)
                .build()
                .await
                .unwrap();
            assert!(durable.checkpoints().is_none(), "the checkpoints are in PostgreSQL");
        }
    }
}

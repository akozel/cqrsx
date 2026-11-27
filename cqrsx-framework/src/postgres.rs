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
//! columns before it starts ([`PostgresOpenError::Schema`]). `sql/requeue-failed-outbox.sql`
//! ([`REQUEUE_FAILED_OUTBOX_TASK`]) is an operator's statement, not a schema: it returns one failed task to the queue.
//! The children hold what is not the module's contract: `settings` the settings of the pools and their plan, `open` the opening
//! of the pools with the probe of the schema and the error of both, `stores` the framework's stores over PostgreSQL.
//!
//! Derived in part from `postgres-es` 0.5.0 (Apache-2.0), copyright 2023 Serverless Technology Consulting, LLC; the
//! text of the license is in `cqrsx-framework/licenses/`, the notice in `doc/components.md#upstream-attribution`.
#[cfg(feature = "projections-postgres")]
pub mod checkpoint_store;
mod error;
pub mod event_repository;
mod open;
pub mod outbox;
pub mod pool;
mod settings;
mod storage_failure;
pub(crate) mod stores;
pub mod task_queue;
#[cfg(feature = "projections-postgres")]
pub mod view_repository;

use self::event_repository::PostgresEventRepository;
pub(crate) use self::settings::VARIABLES;
pub use self::{
    open::PostgresOpenError,
    settings::{
        DEFAULT_DATABASE_HISTORY_POOL_SIZE, DEFAULT_DATABASE_MAIN_POOL_SIZE, DEFAULT_DATABASE_PROJECTION_POOL_SIZE,
        DEFAULT_DATABASE_URL, HISTORY_IDLE_TIMEOUT, PoolPlan, PoolSpec, PostgresSettings,
    },
};
use sqlx::PgPool;
use std::sync::Arc;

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

/// The names of the framework's pools, in its errors and its description.
const MAIN_POOL: &str = "main";
const HISTORY_POOL: &str = "history";
const PROJECTION_POOL: &str = "projection";

/// The three pools of a framework over PostgreSQL, opened by the framework as the settings plan them, or by the application
/// (`Builder::postgres_pools`).
#[derive(Clone, Debug)]
pub struct PostgresPools {
    /// Commands, the task queue, the checkpoints and the views in PostgreSQL, the count of a lag: short statements under
    /// the statement timeout.
    pub main: PgPool,
    /// The processors' reads of the journal, apart from the commands' connections.
    pub projection: PgPool,
    /// Whole-history reads: verify, the size of the journal, the history of one aggregate (feature `operation-utils`).
    pub history: PgPool,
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

//! The framework's stores over PostgreSQL: the pools, and where the views live. They open the stores and install the
//! components over them for `crate::stores`.

use super::{
    PostgresPools,
    event_repository::PostgresEventRepository,
    open::{open_pools, probe, tables_to_probe},
    outbox::PostgresEventRepositoryWithOutbox,
    task_queue::PostgresTaskQueue,
};
#[cfg(feature = "projections-postgres")]
use super::{checkpoint_store::PostgresCheckpointStore, view_repository::PostgresViewRepository};
#[cfg(feature = "test-utils")]
use crate::memory::MemoryProjectionStore;
#[cfg(any(feature = "test-utils", feature = "projections-postgres", feature = "projections-mongodb"))]
use crate::stores::ProjectionStoreKind;
use crate::{
    build::{
        BuildError,
        formats::{FormatSource, JournalChecker, check_stored_formats},
        install::{ExecutorParts, ViewParts},
    },
    settings::Settings,
    stores::StoreChoice,
};
use cqrsx_core::{
    command::executor::StoreCommandExecutor,
    domain::{aggregate::Aggregate, command::Command, rejection::Rejection},
    journal::store::EventSourcedStore,
    reactions::Reactions,
    view::View,
};
#[cfg(feature = "operation-utils")]
use cqrsx_core::{
    domain::event::EventEnvelope,
    journal::{
        AggregateStore, PersistenceError,
        check::{JournalCheck, check_journal},
    },
};
use std::num::NonZeroUsize;
#[cfg(feature = "projections-postgres")]
use std::sync::Arc;

/// The framework's stores over PostgreSQL: the pools of the journal, the outbox and the task queue, and where the views
/// live (PostgreSQL, MongoDB, memory, or nowhere when the framework has none).
pub(crate) struct PostgresStores {
    pools: PostgresPools,
    projections: OpenedProjectionStore,
}

/// Where a framework over PostgreSQL keeps the views and their checkpoints.
enum OpenedProjectionStore {
    #[cfg(feature = "test-utils")]
    Memory(MemoryProjectionStore),
    #[cfg(feature = "projections-postgres")]
    Postgres,
    #[cfg(feature = "projections-mongodb")]
    MongoDb(::mongodb::Database),
    /// The framework has no views: nothing reads a store of the views.
    None,
}

impl PostgresStores {
    /// The stores `choice` names, over the pools and the client the application handed over or opened now, in the order of
    /// the plan (main, projection, history). What the framework opens it asks at once for what it will use: the tables of
    /// the journal, the unique index of its commands and the index of its formats, of the checkpoints and of each view of
    /// `views`, the database of MongoDB, and the stored formats of the journals of `journals`, the aggregate types the
    /// modules name: a format the events of a type do not list refuses the build. The formats are read over the
    /// connection that asked for the schema, with the statement timeout of the main pool, so the start opens one
    /// connection of a pool and no more. What the application hands over is its own and is not asked.
    pub(crate) async fn open(
        choice: StoreChoice,
        settings: &Settings,
        views: &[&'static str],
        journals: &[JournalChecker],
    ) -> Result<Self, BuildError> {
        let pools = match choice.pools {
            Some(pools) => pools,
            None => {
                let pools = open_pools(settings).await?;
                let mut connection = probe(&pools.main, &tables_to_probe(choice.projections, views)).await?;
                let journal = PostgresEventRepository::new(pools.main.clone());
                let mut source = FormatSource::Postgres {
                    journal: &journal,
                    connection: &mut connection,
                };
                check_stored_formats(&mut source, journals).await?;
                pools
            }
        };
        let projections = match choice.projections {
            #[cfg(feature = "test-utils")]
            Some(ProjectionStoreKind::Memory) => OpenedProjectionStore::Memory(MemoryProjectionStore::new()),
            #[cfg(feature = "projections-mongodb")]
            Some(ProjectionStoreKind::MongoDb) => {
                OpenedProjectionStore::MongoDb(crate::mongodb::database(choice.client, settings).await?)
            }
            #[cfg(feature = "projections-postgres")]
            Some(ProjectionStoreKind::Postgres) => OpenedProjectionStore::Postgres,
            None => OpenedProjectionStore::None,
        };
        Ok(Self { pools, projections })
    }

    /// The executor of `A` over the journal's store with `parts`, a snapshot every `snapshot_every` events.
    pub(crate) fn executor<A>(
        &self,
        snapshot_every: NonZeroUsize,
        parts: ExecutorParts<A>,
    ) -> StoreCommandExecutor<A, EventSourcedStore<PostgresEventRepositoryWithOutbox, A>>
    where
        A: Reactions + Clone + 'static,
        A::Command: Command + Clone,
        A::Rejection: Rejection + Send + 'static,
    {
        parts.over(
            EventSourcedStore::new(PostgresEventRepositoryWithOutbox::new(self.pools.main.clone()))
                .with_snapshots(snapshot_every),
        )
    }

    /// Installs the processor of `V` over the journal and the checkpoints of the views' store, and the repository of its
    /// documents, which the queries read; `parts` registers them.
    ///
    /// # Errors
    /// [`BuildError::ViewsWithoutStore`] when the framework has no views' store, which the build refuses before;
    /// [`BuildError::ViewTypeTwice`] for a view in memory.
    #[cfg_attr(
        not(any(feature = "test-utils", feature = "projections-postgres", feature = "projections-mongodb")),
        expect(
            unused_variables,
            clippy::extra_unused_type_parameters,
            clippy::needless_pass_by_value,
            reason = "without a store of the views no view is installed"
        )
    )]
    pub(crate) fn install_view<V: View<A> + PartialEq + 'static, A: Aggregate + 'static>(
        &mut self,
        parts: ViewParts<'_>,
    ) -> Result<(), BuildError> {
        match &mut self.projections {
            OpenedProjectionStore::None => Err(BuildError::ViewsWithoutStore),
            #[cfg(feature = "test-utils")]
            OpenedProjectionStore::Memory(views) => {
                let (feed, history_journal, lag_journal) = self.pools.view_readers();
                views.install_view::<V, A, _, _, _>(feed, history_journal, lag_journal, parts)
            }
            #[cfg(feature = "projections-postgres")]
            OpenedProjectionStore::Postgres => {
                let (feed, history_journal, lag_journal) = self.pools.view_readers();
                let main = self.pools.main.clone();
                let documents = Arc::new(PostgresViewRepository::<V, A>::new(main.clone()));
                let checkpoints = Arc::new(PostgresCheckpointStore::new(main));
                parts.register::<V, A, _, _, _, _, _>(feed, checkpoints, documents, history_journal, lag_journal);
                Ok(())
            }
            #[cfg(feature = "projections-mongodb")]
            OpenedProjectionStore::MongoDb(database) => {
                let (feed, history_journal, lag_journal) = self.pools.view_readers();
                crate::mongodb::install_view::<V, A, _, _, _>(database, feed, history_journal, lag_journal, parts);
                Ok(())
            }
        }
    }

    /// The task queue over the journal's outbox.
    pub(crate) fn task_queue(&self) -> PostgresTaskQueue {
        PostgresTaskQueue::new(self.pools.main.clone())
    }

    /// Closes the pools in the order they were opened: the main pool, the projection pool, the history pool.
    pub(crate) async fn close(&self) {
        self.pools.main.close().await;
        self.pools.projection.close().await;
        self.pools.history.close().await;
    }

    /// The committed events of the aggregate `id`, from the journal alone, without a snapshot, through the pool of
    /// whole-history reads, without a statement timeout.
    #[cfg(feature = "operation-utils")]
    pub(crate) async fn history<A: Aggregate>(&self, id: &str) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        EventSourcedStore::<_, A>::new(PostgresEventRepository::new(self.pools.history.clone()))
            .load_events(id)
            .await
    }

    /// The check of the whole journal of the aggregate type `A`, through the pool of whole-history reads, without a
    /// statement timeout.
    #[cfg(feature = "operation-utils")]
    pub(crate) async fn check_journal<A: Aggregate>(&self) -> Result<JournalCheck, PersistenceError> {
        check_journal::<A>(&PostgresEventRepository::new(self.pools.history.clone())).await
    }

    /// The views in memory; `None` when the framework keeps its views in PostgreSQL or MongoDB, or has none.
    #[cfg(feature = "test-utils")]
    pub(crate) fn memory_projections(&self) -> Option<&MemoryProjectionStore> {
        match &self.projections {
            OpenedProjectionStore::Memory(views) => Some(views),
            #[cfg(feature = "projections-postgres")]
            OpenedProjectionStore::Postgres => None,
            #[cfg(feature = "projections-mongodb")]
            OpenedProjectionStore::MongoDb(_) => None,
            OpenedProjectionStore::None => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{postgres::Postgres, settings::Settings};
    use cqrsx_core::domain::command::CommandId;
    use sqlx::postgres::PgPoolOptions;
    use std::time::Duration;

    /// G-01, G-05, G-07: the executor of an aggregate over PostgreSQL is the core of the settings, as in memory.
    /// An executor over PostgreSQL is the command executor over the outbox repository: it prints its attempt, and
    /// a store that does not answer is `Unavailable` and heard as such by its observer.
    #[tokio::test]
    async fn an_executor_over_postgres_prints_its_attempt_and_reports_an_unreachable_store_to_its_observer() {
        use crate::postgres::outbox::PostgresEventRepositoryWithOutbox;
        use crate::test_support::{Book, Show};
        use cqrsx_core::{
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
                    Outcome::Accepted { .. } | Outcome::Rejected(_) | Outcome::Conflict | Outcome::Duplicate { .. } => "ran",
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
                .with_commit_wakeup(cqrsx_core::journal::wakeup::CommitWakeup::new())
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
            executor
                .execute(&"show".into(), CommandId::generate(), book)
                .await
                .map(|report| report.events.len()),
            Err(CommandError::Unavailable)
        );
        assert_eq!(*heard.0.lock().unwrap(), ["unavailable"]);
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
            projection: lazy(),
            history: lazy(),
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

    #[cfg(feature = "operation-utils")]
    #[tokio::test]
    async fn a_failed_read_of_one_journal_fails_the_check_of_all() {
        use crate::{Cqrsx, memory::InMemory, test_support::*};
        let lazy = || {
            PgPoolOptions::new()
                .acquire_timeout(Duration::from_millis(200))
                .connect_lazy_with("postgresql://shop@127.0.0.1:1/shop".parse().unwrap())
        };
        let pools = PostgresPools {
            main: lazy(),
            projection: lazy(),
            history: lazy(),
        };
        let cqrsx = Cqrsx::with_settings(Settings::default())
            .event_store(Postgres)
            .projections(InMemory)
            .postgres_pools(pools)
            .module(shows)
            .module(wallets)
            .build()
            .await
            .unwrap();
        assert!(
            cqrsx.check_journal::<Show>().await.is_err(),
            "nobody listens on the history pool"
        );
        assert!(
            cqrsx.check_journals().await.is_err(),
            "the journal of a type that cannot be read is the error of the check of all"
        );
    }

    #[tokio::test]
    async fn the_executors_over_postgres_take_the_settings_of_the_framework() {
        use crate::{
            Cqrsx,
            memory::InMemory,
            stores::{JournalExecutor, OpenedStores},
            test_support::*,
        };
        use cqrsx_core::{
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
            projection: lazy(),
            history: lazy(),
        };
        let cqrsx = Cqrsx::with_settings(settings)
            .event_store(Postgres)
            .projections(InMemory)
            .postgres_pools(pools)
            .module(shows)
            .build()
            .await
            .unwrap();
        let Some(JournalExecutor::Postgres(executor)) = cqrsx.executor_of::<Show>() else {
            panic!("the executor of a framework over PostgreSQL is PostgreSQL's");
        };
        let printed = format!("{executor:?}");
        assert!(
            printed.contains(&format!("retry_policy: {retry:?}, lock_limits: {limits:?}")),
            "{printed}"
        );
        assert!(
            matches!(&cqrsx.stores, OpenedStores::Postgres { .. }),
            "the stores of a framework over PostgreSQL are PostgreSQL's"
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
                projection: lazy(),
                history: lazy(),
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

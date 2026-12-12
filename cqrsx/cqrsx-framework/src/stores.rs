//! Where a framework keeps its data: the one module that asks which store the builder chose. Everything else takes the
//! answer through the methods of [`OpenedStores`]: the executor of an aggregate type, the installation of a view, the task
//! queue, the history, closing the pools, and what the stores in memory give a test.
//!
//! The choice is a record of the builder ([`StoreChoice`], with the kinds [`EventStoreKind`] and
//! [`ProjectionStoreKind`]) until the stores are opened ([`StoreChoice::open`]), and [`OpenedStores`] after.
#[cfg(feature = "test-utils")]
use crate::build::formats::{FormatSource, check_stored_formats};
#[cfg(feature = "test-utils")]
use crate::memory::{MemoryProjectionStore, MemoryStores};
#[cfg(feature = "projections-mongodb")]
use crate::mongodb::MongoDbSettings;
#[cfg(feature = "event-store-postgres")]
use crate::postgres::{
    PostgresPools, PostgresSettings, outbox::PostgresEventRepositoryWithOutbox, stores::PostgresStores,
    task_queue::PostgresTaskQueue,
};
use crate::{
    build::{
        BuildError,
        formats::JournalChecker,
        install::{ExecutorParts, ViewParts},
    },
    settings::{Settings, SettingsError, variables::VariableReader},
};
#[cfg(feature = "test-utils")]
use cqrsx_core::memory::event_repository::MemoryEventRepository;
#[cfg(feature = "test-utils")]
use cqrsx_core::memory::task_queue::MemoryTaskQueue;
use cqrsx_core::{
    command::{CommandError, CommandExecutor, CommitReport, executor::StoreCommandExecutor, metadata::CommandMetadata},
    domain::{
        aggregate::Aggregate,
        command::{Command, CommandId},
        rejection::Rejection,
    },
    journal::store::EventSourcedStore,
    reactions::Reactions,
    task::format::TaskFormat,
    view::View,
    worker::queue::{
        TaskProcessingError, TaskQueue, TasksWithoutHandler,
        lease::LeasedTask,
        settlement::{LeaseRecoveryReport, SettlementRequest, SettlementResult},
    },
};
#[cfg(feature = "operation-utils")]
use cqrsx_core::{
    domain::event::EventEnvelope,
    journal::{PersistenceError, check::JournalCheck},
};
use std::{num::NonZeroUsize, sync::Arc, time::Duration};

/// The settings of the stores the framework opens: each with the feature of its store.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct StoreSettings {
    #[cfg(feature = "event-store-postgres")]
    pub(crate) postgres: PostgresSettings,
    #[cfg(feature = "projections-mongodb")]
    pub(crate) mongodb: MongoDbSettings,
}

impl StoreSettings {
    /// The stores' settings from their variables.
    #[cfg_attr(
        not(any(feature = "event-store-postgres", feature = "projections-mongodb")),
        expect(unused_variables, reason = "without a store there is no setting of one")
    )]
    pub(crate) fn read(read: &VariableReader) -> Result<Self, SettingsError> {
        Ok(Self {
            #[cfg(feature = "event-store-postgres")]
            postgres: PostgresSettings::read(read)?,
            #[cfg(feature = "projections-mongodb")]
            mongodb: MongoDbSettings::read(read)?,
        })
    }

    /// The names of the stores' variables, in the order of the description.
    #[cfg_attr(
        not(any(feature = "event-store-postgres", feature = "projections-mongodb")),
        expect(unused_mut, reason = "without a store there is no variable of one")
    )]
    pub(crate) fn variables() -> Vec<&'static str> {
        let mut names = Vec::new();
        #[cfg(feature = "event-store-postgres")]
        names.extend(crate::postgres::VARIABLES);
        #[cfg(feature = "projections-mongodb")]
        names.extend(crate::mongodb::VARIABLES);
        names
    }

    /// The stores' entries of the description of the settings.
    #[cfg_attr(
        not(any(feature = "event-store-postgres", feature = "projections-mongodb")),
        expect(unused_variables, unused_mut, reason = "without a store there is no entry of one")
    )]
    pub(crate) fn entries(&self, name: &dyn Fn(&str) -> String, application_name: &str) -> Vec<(String, String)> {
        let mut entries = Vec::new();
        #[cfg(feature = "event-store-postgres")]
        entries.extend(self.postgres.entries(name, application_name));
        #[cfg(feature = "projections-mongodb")]
        entries.extend(self.mongodb.entries(name, application_name));
        entries
    }
}

// The kinds are `pub` in this private module: the sealed traits of the markers (`build::sealed`) name them in a constant
// that is reachable at `pub` through `EventStore`/`ProjectionStore`; nothing outside the crate can name the kinds.
/// The journal a framework is built with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventStoreKind {
    #[cfg(feature = "test-utils")]
    Memory,
    #[cfg(feature = "event-store-postgres")]
    Postgres,
}

impl EventStoreKind {
    /// Whether the journal outlives the process.
    pub fn is_durable(self) -> bool {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory => false,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres => true,
        }
    }
}

/// The views' store a framework is built with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProjectionStoreKind {
    #[cfg(feature = "test-utils")]
    Memory,
    #[cfg(feature = "projections-postgres")]
    Postgres,
    #[cfg(feature = "projections-mongodb")]
    MongoDb,
}

impl ProjectionStoreKind {
    /// The name of the store when it outlives the process.
    pub fn durable_name(self) -> Option<&'static str> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory => None,
            #[cfg(feature = "projections-postgres")]
            Self::Postgres => Some("PostgreSQL"),
            #[cfg(feature = "projections-mongodb")]
            Self::MongoDb => Some("MongoDB"),
        }
    }
}

/// The stores the builder chose (`event_store(..)`, `projections(..)`), and what the application opened for them.
#[derive(Default)]
pub(crate) struct StoreChoice {
    pub(crate) event_store: Option<EventStoreKind>,
    pub(crate) projections: Option<ProjectionStoreKind>,
    #[cfg(feature = "event-store-postgres")]
    pub(crate) pools: Option<PostgresPools>,
    #[cfg(feature = "projections-mongodb")]
    pub(crate) client: Option<::mongodb::Client>,
}

impl StoreChoice {
    /// The framework has its journal, and its views have a store when there are views: the kind of the journal.
    pub(crate) fn ensure_chosen(&self, has_views: bool) -> Result<EventStoreKind, BuildError> {
        let event_store = self.event_store.ok_or(BuildError::NoJournal)?;
        if has_views && self.projections.is_none() {
            return Err(BuildError::ViewsWithoutStore);
        }
        Ok(event_store)
    }

    /// The chosen stores (`event_store`, the kind [`ensure_chosen`](Self::ensure_chosen) gave), opened
    /// now or taken from the application: in memory (a test), or in PostgreSQL with the views in PostgreSQL, in MongoDB or
    /// in memory ([`PostgresStores::open`]). The views' store, and with it the checkpoints, exists only when the builder
    /// chose one: a framework without views has none. What the framework opens it asks at once for what it will use, so
    /// that a schema not applied or a journal without its indexes fails here; stores the application hands over are its
    /// own and are not asked. The journal is asked also for the stored formats of `journals`, the aggregate types the
    /// modules name: a format the events of a type do not list refuses the build
    /// ([`check_stored_formats`](crate::build::formats::check_stored_formats)); the journal in memory is new and holds
    /// none.
    #[cfg_attr(
        not(feature = "event-store-postgres"),
        expect(unused_variables, reason = "nothing to open or to ask in memory")
    )]
    pub(crate) async fn open(
        self,
        event_store: EventStoreKind,
        settings: &Settings,
        views: &[&'static str],
        journals: &[JournalChecker],
    ) -> Result<OpenedStores, BuildError> {
        match event_store {
            #[cfg(feature = "test-utils")]
            EventStoreKind::Memory => {
                let projections = matches!(self.projections, Some(ProjectionStoreKind::Memory)).then(MemoryProjectionStore::new);
                let stores = MemoryStores::new(projections);
                check_stored_formats(&mut FormatSource::Memory(&stores.journal), journals).await?;
                Ok(OpenedStores::Memory(stores))
            }
            #[cfg(feature = "event-store-postgres")]
            EventStoreKind::Postgres => Ok(OpenedStores::Postgres(
                PostgresStores::open(self, settings, views, journals).await?,
            )),
        }
    }
}

/// Where the framework keeps the journal, the snapshots, the outbox and the task queue, and its views: each store
/// answers for itself.
pub(crate) enum OpenedStores {
    #[cfg(feature = "test-utils")]
    Memory(MemoryStores),
    #[cfg(feature = "event-store-postgres")]
    Postgres(PostgresStores),
}

impl OpenedStores {
    /// The executor of `A` over the journal's store with `parts`, a snapshot every `snapshot_every` events.
    pub(crate) fn executor<A>(&self, snapshot_every: NonZeroUsize, parts: ExecutorParts<A>) -> JournalExecutor<A>
    where
        A: Reactions + Clone + 'static,
        A::Command: Command + Clone,
        A::Rejection: Rejection + Send + 'static,
    {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(stores) => JournalExecutor::Memory(stores.executor(snapshot_every, parts)),
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(stores) => JournalExecutor::Postgres(stores.executor(snapshot_every, parts)),
        }
    }

    /// Installs the processor of `V` over the journal and the checkpoints of the views' store, and the repository of its
    /// documents, which the queries read; `parts` registers them.
    pub(crate) fn install_view<V: View<A> + PartialEq + 'static, A: Aggregate + 'static>(
        &mut self,
        parts: ViewParts<'_>,
    ) -> Result<(), BuildError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(stores) => stores.install_view::<V, A>(parts),
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(stores) => stores.install_view::<V, A>(parts),
        }
    }

    /// The task queue over the journal's outbox.
    pub(crate) fn task_queue(&self) -> Arc<JournalTaskQueue> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(stores) => Arc::new(JournalTaskQueue::Memory(stores.task_queue.clone())),
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(stores) => Arc::new(JournalTaskQueue::Postgres(stores.task_queue())),
        }
    }

    /// Closes what the stores hold open: the pools of a framework over PostgreSQL.
    pub(crate) async fn close(&self) {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(stores) => stores.close().await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(stores) => stores.close().await,
        }
    }

    /// The committed events of the aggregate `id`, from the journal alone, without a snapshot.
    #[cfg(feature = "operation-utils")]
    pub(crate) async fn history<A: Aggregate>(&self, id: &str) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(stores) => stores.history(id).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(stores) => stores.history(id).await,
        }
    }

    /// The check of the whole journal of the aggregate type `A`.
    #[cfg(feature = "operation-utils")]
    pub(crate) async fn check_journal<A: Aggregate>(&self) -> Result<JournalCheck, PersistenceError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(stores) => stores.check_journal::<A>().await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(stores) => stores.check_journal::<A>().await,
        }
    }

    /// The stores in memory; `None` when the framework keeps its journal in PostgreSQL.
    #[cfg(feature = "test-utils")]
    pub(crate) fn memory(&self) -> Option<&MemoryStores> {
        match self {
            Self::Memory(stores) => Some(stores),
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(_) => None,
        }
    }

    /// The views in memory; `None` when the framework keeps its views in PostgreSQL or MongoDB, or has none.
    #[cfg(feature = "test-utils")]
    pub(crate) fn memory_projections(&self) -> Option<&MemoryProjectionStore> {
        match self {
            Self::Memory(stores) => stores.projections(),
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(stores) => stores.memory_projections(),
        }
    }
}

/// The executor of one aggregate type over the framework's journal: the variants are the stores, so a command from an
/// entry point waits for the store's own future, without an allocation.
pub(crate) enum JournalExecutor<A: Aggregate> {
    #[cfg(feature = "test-utils")]
    Memory(StoreCommandExecutor<A, EventSourcedStore<MemoryEventRepository, A>>),
    #[cfg(feature = "event-store-postgres")]
    Postgres(StoreCommandExecutor<A, EventSourcedStore<PostgresEventRepositoryWithOutbox, A>>),
}

impl<A> CommandExecutor<A> for JournalExecutor<A>
where
    A: Aggregate + Clone + 'static,
    A::Command: Clone + 'static,
    A::Rejection: Send + 'static,
{
    async fn execute_with_metadata(
        &self,
        id: &A::Id,
        command_id: CommandId,
        command: A::Command,
        metadata: CommandMetadata,
    ) -> Result<CommitReport<A>, CommandError<A::Rejection>> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(executor) => executor.execute_with_metadata(id, command_id, command, metadata).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(executor) => executor.execute_with_metadata(id, command_id, command, metadata).await,
        }
    }
}

/// The task queue of the framework's journal: the variants are the stores. The core's [`TaskQueue`] returns
/// `impl Future`, so it cannot be a trait object.
pub(crate) enum JournalTaskQueue {
    #[cfg(feature = "test-utils")]
    Memory(Arc<MemoryTaskQueue>),
    #[cfg(feature = "event-store-postgres")]
    Postgres(PostgresTaskQueue),
}

impl TaskQueue for JournalTaskQueue {
    async fn claim(
        &self,
        format: &TaskFormat,
        owner: &str,
        limit: usize,
        lease_duration: Duration,
    ) -> Result<Vec<LeasedTask>, TaskProcessingError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(queue) => queue.claim(format, owner, limit, lease_duration).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(queue) => queue.claim(format, owner, limit, lease_duration).await,
        }
    }

    async fn settle(&self, task: &LeasedTask, request: SettlementRequest) -> Result<SettlementResult, TaskProcessingError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(queue) => queue.settle(task, request).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(queue) => queue.settle(task, request).await,
        }
    }

    async fn recover_expired(&self, limit: usize) -> Result<LeaseRecoveryReport, TaskProcessingError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(queue) => queue.recover_expired(limit).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(queue) => queue.recover_expired(limit).await,
        }
    }

    async fn without_handler(
        &self,
        handled: &[TaskFormat],
        waiting: Duration,
    ) -> Result<Vec<TasksWithoutHandler>, TaskProcessingError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(queue) => queue.without_handler(handled, waiting).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(queue) => queue.without_handler(handled, waiting).await,
        }
    }
}

//! The stores of the framework in memory, over `cqrsx_core::memory` (the core's feature `test-utils`, which this feature
//! enables); `InMemory` lets a builder choose them.
use crate::{
    build::{
        BuildError,
        install::{ExecutorParts, ViewParts},
    },
    views::{HistoryJournal, JournalLag},
};
#[cfg(feature = "operation-utils")]
use crate::{operation_utils::JournalSize, views::JournalTotals};
use cqrsx_core::{
    command::executor::StoreCommandExecutor,
    domain::{aggregate::Aggregate, command::Command, rejection::Rejection},
    journal::{PersistenceError, feed::Position, repository::EventRepository, store::EventSourcedStore},
    memory::{
        checkpoint_store::MemoryCheckpointStore, event_repository::MemoryEventRepository, task_queue::MemoryTaskQueue,
        view_repository::MemoryViewRepository,
    },
    reactions::Reactions,
    view::View,
};
#[cfg(feature = "operation-utils")]
use cqrsx_core::{
    domain::event::EventEnvelope,
    journal::{
        AggregateStore,
        check::{JournalCheck, check_journal},
    },
};
use std::{
    any::{Any, TypeId},
    collections::HashMap,
    future::Future,
    num::NonZeroUsize,
    sync::Arc,
};

/// The stores in memory as the choice of a builder: `Builder::event_store(InMemory)` for the journal, with its outbox
/// and the task queue, and `Builder::projections(InMemory)` for the views and their checkpoints. For tests: a framework
/// that keeps its data in memory loses it with the process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InMemory;

/// The framework's stores in memory: the journal with its outbox and task queue, and the views when the builder chose
/// `projections(InMemory)`; without them a framework has no checkpoints either.
pub(crate) struct MemoryStores {
    pub(crate) journal: MemoryEventRepository,
    /// The task queue over the journal's outbox.
    pub(crate) task_queue: Arc<MemoryTaskQueue>,
    projections: Option<MemoryProjectionStore>,
}

impl MemoryStores {
    /// An empty journal with `projections`, the views' store the builder chose, if any. Nothing to open in memory, and
    /// a journal that holds no event has no stored format the build could not read.
    pub(crate) fn new(projections: Option<MemoryProjectionStore>) -> Self {
        let journal = MemoryEventRepository::default();
        Self {
            task_queue: Arc::new(MemoryTaskQueue::new(journal.clone())),
            journal,
            projections,
        }
    }

    /// The executor of `A` over the journal's store with `parts`, a snapshot every `snapshot_every` events.
    pub(crate) fn executor<A>(
        &self,
        snapshot_every: NonZeroUsize,
        parts: ExecutorParts<A>,
    ) -> StoreCommandExecutor<A, EventSourcedStore<MemoryEventRepository, A>>
    where
        A: Reactions + Clone + 'static,
        A::Command: Command + Clone,
        A::Rejection: Rejection + Send + 'static,
    {
        parts.over(EventSourcedStore::new(self.journal.clone()).with_snapshots(snapshot_every))
    }

    /// Installs the processor of `V` over the journal and the views' store; `parts` registers them.
    ///
    /// # Errors
    /// [`BuildError::ViewsWithoutStore`] when the builder chose no `projections(..)`, which the build refuses before;
    /// [`BuildError::ViewTypeTwice`] as [`MemoryProjectionStore::documents`].
    pub(crate) fn install_view<V: View<A> + PartialEq + 'static, A: Aggregate + 'static>(
        &mut self,
        parts: ViewParts<'_>,
    ) -> Result<(), BuildError> {
        let journal = &self.journal;
        let projections = self.projections.as_mut().ok_or(BuildError::ViewsWithoutStore)?;
        projections.install_view::<V, A, _, _, _>(Arc::new(journal.clone()), journal.clone(), journal.clone(), parts)
    }

    /// Nothing to close in memory.
    pub(crate) async fn close(&self) {}

    /// The committed events of the aggregate `id`, from the journal alone, without a snapshot.
    #[cfg(feature = "operation-utils")]
    pub(crate) async fn history<A: Aggregate>(&self, id: &str) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        EventSourcedStore::<_, A>::new(self.journal.clone()).load_events(id).await
    }

    /// The check of the whole journal of the aggregate type `A`.
    #[cfg(feature = "operation-utils")]
    pub(crate) async fn check_journal<A: Aggregate>(&self) -> Result<JournalCheck, PersistenceError> {
        check_journal::<A>(&self.journal).await
    }

    /// The views' store; `None` when the builder chose no `projections(InMemory)`.
    pub(crate) fn projections(&self) -> Option<&MemoryProjectionStore> {
        self.projections.as_ref()
    }
}

/// The projections' store in memory: the checkpoints of the processors and the repository of every view.
pub(crate) struct MemoryProjectionStore {
    pub(crate) checkpoints: Arc<MemoryCheckpointStore>,
    /// The repository of every view in memory, by the view's type: an `Arc<MemoryViewRepository<V, A>>`.
    documents: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl MemoryProjectionStore {
    pub(crate) fn new() -> Self {
        Self {
            checkpoints: Arc::default(),
            documents: HashMap::new(),
        }
    }

    /// Installs the processor of `V` over `feed` and the checkpoints here, and the repository of its documents, which the
    /// queries read; `history_journal` and `lag_journal` are the journal's readers of the view. `parts` registers them.
    pub(crate) fn install_view<V, A, R, H, K>(
        &mut self,
        feed: Arc<R>,
        history_journal: H,
        lag_journal: K,
        parts: ViewParts<'_>,
    ) -> Result<(), BuildError>
    where
        V: View<A> + PartialEq + 'static,
        A: Aggregate + 'static,
        R: EventRepository + 'static,
        H: HistoryJournal + 'static,
        K: JournalLag + 'static,
    {
        let documents = self.documents::<V, A>()?;
        parts.register::<V, A, _, _, _, _, _>(feed, self.checkpoints.clone(), documents, history_journal, lag_journal);
        Ok(())
    }

    /// The repository of the view `V` in memory, made on the first call.
    ///
    /// # Errors
    /// [`BuildError::ViewTypeTwice`] when the type was installed for another aggregate type: the build refuses that
    /// before, so this is a violated invariant.
    pub(crate) fn documents<V: View<A> + 'static, A: Aggregate + 'static>(
        &mut self,
    ) -> Result<Arc<MemoryViewRepository<V, A>>, BuildError> {
        let documents = self
            .documents
            .entry(TypeId::of::<V>())
            .or_insert_with(|| Arc::new(MemoryViewRepository::<V, A>::default()));
        documents.clone().downcast().map_err(|_| {
            let view = std::any::type_name::<V>();
            tracing::error!(
                component = "framework",
                operation = "install_view",
                view_type = view,
                "the view type is installed for two aggregate types"
            );
            BuildError::ViewTypeTwice(view)
        })
    }

    /// The repository of the view `V` if a view of that type was installed.
    pub(crate) fn find<V: View<A> + 'static, A: Aggregate + 'static>(&self) -> Option<&MemoryViewRepository<V, A>> {
        let documents = self.documents.get(&TypeId::of::<V>())?;
        documents.downcast_ref::<MemoryViewRepository<V, A>>()
    }
}

impl JournalLag for MemoryEventRepository {
    fn count_after<A: Aggregate>(&self, after: Position, cap: u64) -> impl Future<Output = Result<u64, PersistenceError>> + Send {
        MemoryEventRepository::count_after::<A>(self, after, cap)
    }
}

#[cfg(feature = "operation-utils")]
impl JournalSize for MemoryEventRepository {
    async fn totals<A: Aggregate>(&self) -> Result<JournalTotals, PersistenceError> {
        let events = MemoryEventRepository::count_after::<A>(self, Position::START, u64::MAX).await?;
        let (mut aggregates, mut after) = (0, String::new());
        loop {
            let page = self.aggregate_ids_after::<A>(&after, 100).await?;
            let Some(last) = page.last() else {
                return Ok(JournalTotals { events, aggregates });
            };
            after = last.clone();
            aggregates += page.len() as u64;
        }
    }
}

//! The stores of the framework in memory, over `cqrsx::memory` (the core's feature `test-utils`, which this feature
//! enables); `InMemory` lets a builder choose them.
use crate::build::BuildError;
use cqrsx::{
    domain::aggregate::Aggregate,
    memory::{
        checkpoint_store::MemoryCheckpointStore, event_repository::MemoryEventRepository, task_queue::MemoryTaskQueue,
        view_repository::MemoryViewRepository,
    },
    view::View,
};
use std::{
    any::{Any, TypeId},
    collections::HashMap,
    sync::Arc,
};

/// The stores in memory as the choice of a builder: `Builder::event_store(InMemory)` for the journal, with its outbox
/// and the task queue, and `Builder::projections(InMemory)` for the views and their checkpoints. For tests: a framework
/// that keeps its data in memory loses it with the process.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct InMemory;

/// The journal of the framework in memory with its outbox, and the task queue over that outbox.
pub(crate) struct MemoryJournal {
    pub(crate) journal: MemoryEventRepository,
    pub(crate) queue: Arc<MemoryTaskQueue>,
}

impl MemoryJournal {
    pub(crate) fn new() -> Self {
        let journal = MemoryEventRepository::default();
        Self {
            queue: Arc::new(MemoryTaskQueue::new(journal.clone())),
            journal,
        }
    }
}

/// The views of the framework in memory: the checkpoints of the processors and the repository of every view.
pub(crate) struct MemoryViewStore {
    pub(crate) checkpoints: Arc<MemoryCheckpointStore>,
    /// The repository of every view in memory, by the view's type: an `Arc<MemoryViewRepository<V, A>>`.
    documents: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

impl MemoryViewStore {
    pub(crate) fn new() -> Self {
        Self {
            checkpoints: Arc::default(),
            documents: HashMap::new(),
        }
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

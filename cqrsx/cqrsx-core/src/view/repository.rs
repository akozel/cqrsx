use crate::{domain::aggregate::Aggregate, journal::PersistenceError, view::View};
use std::future::Future;

/// The store of a view's documents, one per aggregate: what [`ViewProjection`](super::projection::ViewProjection)
/// reads and writes, and what the queries read.
pub trait ViewRepository<V, A>: Send + Sync
where
    V: View<A>,
    A: Aggregate,
{
    /// The document of `view_id`, or `None` when the view has none yet.
    fn load(&self, view_id: &str) -> impl Future<Output = Result<Option<V>, PersistenceError>> + Send;

    /// The document of `view_id` with what a write needs next to it (id, revision, last applied event): the
    /// projection's read before it applies events.
    fn load_stored(&self, view_id: &str) -> impl Future<Output = Result<Option<StoredView<V>>, PersistenceError>> + Send;

    /// Writes `view` as the document `context.id` with `context.last_sequence`, if the stored revision is still
    /// `context.revision` (0: no document yet); otherwise `PersistenceError::Conflict`, and the projection reloads.
    fn update_view(&self, view: V, context: ViewMeta) -> impl Future<Output = Result<(), PersistenceError>> + Send;

    /// Every document, ordered by id: by the bytes of the ids (the order of `str`), whatever the store's collation.
    fn list(&self) -> impl Future<Output = Result<Vec<StoredView<V>>, PersistenceError>> + Send;

    /// The documents whose id lies in `[lower, upper)` (compared as [`list`](Self::list) orders them), ordered by id;
    /// none when `lower >= upper`. A key prefix followed by a separator makes a group of ids one range, e.g. the
    /// ledgers `fox:<concert>` of one fan are `range("fox:", "fox;")`.
    fn range(&self, lower: &str, upper: &str) -> impl Future<Output = Result<Vec<StoredView<V>>, PersistenceError>> + Send;

    /// The id, the revision and the last applied event of the document `view_id`, without the document: what a
    /// rebuild needs of the document it replaces. A document that no longer decodes still has them.
    fn load_meta(&self, view_id: &str) -> impl Future<Output = Result<Option<ViewMeta>, PersistenceError>> + Send;
}

/// One stored document as the queries return it: its id, its optimistic revision, the last event of its aggregate it
/// has applied and the view.
#[derive(Debug, Clone, PartialEq)]
pub struct StoredView<V> {
    pub id: String,
    pub revision: i64,
    pub last_sequence: usize,
    pub view: V,
}

/// The stored document's id, revision and last event: what a write needs besides the view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewMeta {
    /// The id of the document: the id of its aggregate.
    pub id: String,
    /// The revision the document was read at, 0 for a new one; a write succeeds only while it is unchanged.
    pub revision: i64,
    /// The last event of the view's aggregate applied to this document; 0 for a new document.
    /// A document takes only event `last_sequence + 1` (see `ViewProjection`), so a repository
    /// stores it next to the version and writes it with the same optimistic check.
    pub last_sequence: usize,
}

impl ViewMeta {
    /// The context of the document `id` read at `revision` with events up to `last_sequence` applied.
    pub fn new(id: String, revision: i64, last_sequence: usize) -> Self {
        Self {
            id,
            revision,
            last_sequence,
        }
    }
}

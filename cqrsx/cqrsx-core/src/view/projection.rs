//! The persisted projection of a view: [`ViewProjection`] folds committed events into stored documents and rebuilds them.

use super::{
    PersistenceErrorObserver, View,
    repository::{StoredView, ViewMeta, ViewRepository},
};
use crate::{
    domain::{aggregate::Aggregate, event::EventEnvelope},
    journal::{PersistenceError, checked_counter_add},
    projection::{EventHandler, RebuildableProjection},
};
use async_trait::async_trait;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    cmp::Ordering,
    fmt::{self, Debug},
    marker::PhantomData,
    num::NonZeroUsize,
    sync::Arc,
};

/// Attempts to write a document on a revision conflict.
const DEFAULT_WRITE_ATTEMPTS: NonZeroUsize = NonZeroUsize::new(16).unwrap();

/// The projection of a view into its repository: it folds the committed events of every aggregate into one stored
/// document per aggregate and reads the documents back.
///
/// A document takes only the next event of its aggregate: events it has applied are skipped, a gap fails the
/// batch before anything is written (`PersistenceError::SequenceGap`). Delivery may therefore repeat events and
/// come from several processes without damaging the document. The projection is named after its view
/// ([`View::NAME`]).
#[must_use]
pub struct ViewProjection<R, V, A>
where
    R: ViewRepository<V, A>,
    V: View<A>,
    A: Aggregate,
{
    view_repository: Arc<R>,
    error_observer: Option<Box<PersistenceErrorObserver>>,
    max_attempts: NonZeroUsize,
    phantom: PhantomData<(V, A)>,
}

// By hand: the repository need not be `Debug`, and the error observer is a closure.
impl<R, V, A> Debug for ViewProjection<R, V, A>
where
    R: ViewRepository<V, A>,
    V: View<A>,
    A: Aggregate,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ViewProjection")
            .field("view", &V::NAME)
            .field("max_attempts", &self.max_attempts)
            .field("error_observer", &self.error_observer.is_some())
            .finish_non_exhaustive()
    }
}

impl<R, V, A> ViewProjection<R, V, A>
where
    R: ViewRepository<V, A>,
    V: View<A>,
    A: Aggregate,
{
    /// Folds the events into the documents of `view_repository`, with 16 write attempts per document and no error
    /// observer.
    ///
    /// ```
    /// # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::{EventEnvelope, Events}};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Default, Serialize, Deserialize)]
    /// # struct Concert;
    /// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    /// # struct SeatBooked;
    /// # impl Events for SeatBooked {
    /// #     fn event_type(&self) -> &'static str {
    /// #         "SeatBooked"
    /// #     }
    /// #     fn event_version(&self) -> i32 {
    /// #         1
    /// #     }
    /// # }
    /// # #[derive(Debug, thiserror::Error)]
    /// # #[error("refused")]
    /// # struct Refused;
    /// # impl Decide<Concert> for () {
    /// #     fn decide(self, _: &Concert, _: &()) -> Result<SeatBooked, Refused> {
    /// #         Err(Refused)
    /// #     }
    /// # }
    /// # impl Aggregate for Concert {
    /// #     const TYPE: &'static str = "concert";
    /// #     type Id = String;
    /// #     type Command = ();
    /// #     type Event = SeatBooked;
    /// #     type Rejection = Refused;
    /// #     type Rules = ();
    /// #     fn apply(&mut self, _: SeatBooked) {}
    /// # }
    /// use cqrsx_core::{
    ///     memory::view_repository::MemoryViewRepository,
    ///     view::{View, projection::ViewProjection},
    /// };
    /// use std::sync::Arc;
    ///
    /// /// The number of seats sold for a concert.
    /// #[derive(Debug, Default, Serialize, Deserialize)]
    /// struct SeatsSold {
    ///     count: u32,
    /// }
    ///
    /// impl View<Concert> for SeatsSold {
    ///     const NAME: &'static str = "seats_sold";
    ///
    ///     fn apply(&mut self, _event: &EventEnvelope<Concert>) {
    ///         self.count += 1;
    ///     }
    /// }
    ///
    /// let repository = Arc::new(MemoryViewRepository::<SeatsSold, Concert>::default());
    /// let projection = ViewProjection::new(repository);
    /// # let _: &ViewProjection<_, SeatsSold, Concert> = &projection;
    /// ```
    pub fn new(view_repository: Arc<R>) -> Self {
        Self {
            view_repository,
            error_observer: None,
            max_attempts: DEFAULT_WRITE_ATTEMPTS,
            phantom: PhantomData,
        }
    }
    /// Sets an observer of the projection's failures: it sees every error of [`load`](Self::load), of
    /// [`handle`](EventHandler::handle) (a read or a write of the view, a gap in the events, a revision conflict once the
    /// retries are spent) and of [`rebuild`](RebuildableProjection::rebuild), before the error is returned. The
    /// observer only looks: the error is still the caller's `Err`, nothing is retried, suppressed or replaced. Without an
    /// observer the errors are returned all the same. A second call replaces the observer.
    ///
    /// _Example: an observer that logs every error._
    /// ```
    /// # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::{EventEnvelope, Events}};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Default, Serialize, Deserialize)]
    /// # struct Concert;
    /// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    /// # struct SeatBooked;
    /// # impl Events for SeatBooked {
    /// #     fn event_type(&self) -> &'static str {
    /// #         "SeatBooked"
    /// #     }
    /// #     fn event_version(&self) -> i32 {
    /// #         1
    /// #     }
    /// # }
    /// # #[derive(Debug, thiserror::Error)]
    /// # #[error("refused")]
    /// # struct Refused;
    /// # impl Decide<Concert> for () {
    /// #     fn decide(self, _: &Concert, _: &()) -> Result<SeatBooked, Refused> {
    /// #         Err(Refused)
    /// #     }
    /// # }
    /// # impl Aggregate for Concert {
    /// #     const TYPE: &'static str = "concert";
    /// #     type Id = String;
    /// #     type Command = ();
    /// #     type Event = SeatBooked;
    /// #     type Rejection = Refused;
    /// #     type Rules = ();
    /// #     fn apply(&mut self, _: SeatBooked) {}
    /// # }
    /// # #[derive(Debug, Default, Serialize, Deserialize)]
    /// # struct SeatsSold {
    /// #     count: u32,
    /// # }
    /// # impl cqrsx_core::view::View<Concert> for SeatsSold {
    /// #     const NAME: &'static str = "seats_sold";
    /// #     fn apply(&mut self, _event: &EventEnvelope<Concert>) {
    /// #         self.count += 1;
    /// #     }
    /// # }
    /// # use cqrsx_core::{memory::view_repository::MemoryViewRepository, view::projection::ViewProjection};
    /// # use std::sync::Arc;
    /// # let projection = ViewProjection::<_, SeatsSold, Concert>::new(Arc::new(MemoryViewRepository::default()));
    /// let projection = projection.with_error_observer(Box::new(|error| tracing::error!(%error, "view projection failed")));
    /// ```
    pub fn with_error_observer(mut self, error_observer: Box<PersistenceErrorObserver>) -> Self {
        self.error_observer = Some(error_observer);
        self
    }

    /// The stored document of `view_id`, or `None` before its first event: the read side of the view, what a query
    /// returns.
    ///
    /// ```
    /// # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::{EventEnvelope, Events}};
    /// # use serde::{Deserialize, Serialize};
    /// # #[derive(Default, Serialize, Deserialize)]
    /// # struct Concert;
    /// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    /// # struct SeatBooked;
    /// # impl Events for SeatBooked {
    /// #     fn event_type(&self) -> &'static str {
    /// #         "SeatBooked"
    /// #     }
    /// #     fn event_version(&self) -> i32 {
    /// #         1
    /// #     }
    /// # }
    /// # #[derive(Debug, thiserror::Error)]
    /// # #[error("refused")]
    /// # struct Refused;
    /// # impl Decide<Concert> for () {
    /// #     fn decide(self, _: &Concert, _: &()) -> Result<SeatBooked, Refused> {
    /// #         Err(Refused)
    /// #     }
    /// # }
    /// # impl Aggregate for Concert {
    /// #     const TYPE: &'static str = "concert";
    /// #     type Id = String;
    /// #     type Command = ();
    /// #     type Event = SeatBooked;
    /// #     type Rejection = Refused;
    /// #     type Rules = ();
    /// #     fn apply(&mut self, _: SeatBooked) {}
    /// # }
    /// # #[derive(Debug, Default, Serialize, Deserialize)]
    /// # struct SeatsSold {
    /// #     count: u32,
    /// # }
    /// # impl cqrsx_core::view::View<Concert> for SeatsSold {
    /// #     const NAME: &'static str = "seats_sold";
    /// #     fn apply(&mut self, _event: &EventEnvelope<Concert>) {
    /// #         self.count += 1;
    /// #     }
    /// # }
    /// # use cqrsx_core::{memory::view_repository::MemoryViewRepository, view::projection::ViewProjection};
    /// # use std::sync::Arc;
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() {
    /// let repository = Arc::new(MemoryViewRepository::<SeatsSold, Concert>::default());
    /// repository.put("concert-7", 1, 3, &SeatsSold { count: 3 }).unwrap();
    /// let projection = ViewProjection::new(repository);
    ///
    /// let sold: Option<SeatsSold> = projection.load("concert-7").await.unwrap();
    /// assert_eq!(sold.map(|view| view.count), Some(3));
    /// assert!(projection.load("concert-8").await.unwrap().is_none());
    /// # }
    /// ```
    pub async fn load(&self, view_id: &str) -> Result<Option<V>, PersistenceError> {
        self.view_repository
            .load_stored(view_id)
            .await
            .map(|option| option.map(|stored| stored.view))
            .inspect_err(|error| self.notify_observer(error))
    }

    /// Limit optimistic view retries, including the first attempt (default: 16).
    pub fn with_max_attempts(mut self, attempts: NonZeroUsize) -> Self {
        self.max_attempts = attempts;
        self
    }

    /// The stored document of `view_id` with its context, or a new one; the id is copied only for a new document.
    async fn load_or_default(&self, view_id: &str) -> Result<(V, ViewMeta), PersistenceError> {
        Ok(match self.view_repository.load_stored(view_id).await? {
            Some(StoredView {
                id,
                revision: version,
                last_sequence,
                view,
            }) => (view, ViewMeta::new(id, version, last_sequence)),
            None => (V::default(), ViewMeta::new(view_id.to_owned(), 0, 0)),
        })
    }

    /// Applies the batch to the stored document under the contiguity rule and writes the document when
    /// something was applied. A revision conflict reloads the document and runs the rule again against what
    /// the other writer left, up to `max_attempts` times.
    pub(crate) async fn apply_events(&self, view_id: &str, events: &[EventEnvelope<A>]) -> Result<(), PersistenceError> {
        let mut attempt = 1;
        loop {
            let (mut view, mut context) = self.load_or_default(view_id).await?;
            if !apply_contiguous(&mut view, &mut context, events)? {
                return Ok(());
            }
            match self.view_repository.update_view(view, context).await {
                Err(PersistenceError::Conflict) if attempt < self.max_attempts.get() => tokio::task::yield_now().await,
                result => return result,
            }
            attempt += 1;
        }
    }

    /// Replaces the stored document with the fold of `history[..prefix]`, written with the version of the
    /// document as loaded; a conflict reloads and runs again, up to `max_attempts` times. A document that is
    /// ahead of the history is newer than the read and is refused (see [`RebuildableProjection::rebuild`]). The
    /// document is replaced without being decoded; a document the view does not read back is not written.
    pub(crate) async fn replace(
        &self,
        view_id: &str,
        history: &[EventEnvelope<A>],
        prefix: usize,
    ) -> Result<(), PersistenceError> {
        let Some(last) = history.last() else {
            return Ok(());
        };
        let Some(events) = history.get(..prefix).filter(|events| !events.is_empty()) else {
            return Err(PersistenceError::Unexpected(
                "rebuild prefix must lie within the history".into(),
            ));
        };
        let mut attempt = 0;
        loop {
            attempt += 1;
            // The document is replaced, so it is not decoded: one of another shape still has a revision.
            let stored = self.view_repository.load_meta(view_id).await?;
            let stored = stored.unwrap_or_else(|| ViewMeta::new(view_id.to_owned(), 0, 0));
            if stored.last_sequence > last.sequence {
                return Err(PersistenceError::Conflict);
            }
            let mut view = V::default();
            let mut context = ViewMeta::new(view_id.to_string(), stored.revision, 0);
            apply_contiguous(&mut view, &mut context, events)?;
            reads_back(&view)?;
            match self.view_repository.update_view(view, context).await {
                Err(PersistenceError::Conflict) if attempt < self.max_attempts.get() => tokio::task::yield_now().await,
                result => return result,
            }
        }
    }

    fn notify_observer(&self, error: &PersistenceError) {
        if let Some(handler) = &self.error_observer {
            (handler)(error);
        }
    }
}

/// A document the view does not read back would refuse its next event and every query: a rebuild does not write it.
fn reads_back<V: Serialize + DeserializeOwned>(view: &V) -> Result<(), PersistenceError> {
    let written = serde_json::to_string(view)?;
    serde_json::from_str::<V>(&written).map(drop).map_err(|error| {
        PersistenceError::Deserialization(format!("the view does not read back the document it writes: {error}").into())
    })
}

/// The contiguity rule: a document takes only the next event of its aggregate.
///
/// An event at or below `context.last_sequence` was applied before and is skipped; the event
/// `last_sequence + 1` is applied and advances `last_sequence`; an event above it is a gap, and nothing of
/// the batch may be written. Returns whether any event was applied.
fn apply_contiguous<V, A>(view: &mut V, context: &mut ViewMeta, events: &[EventEnvelope<A>]) -> Result<bool, PersistenceError>
where
    V: View<A>,
    A: Aggregate,
{
    let mut applied = false;
    for event in events {
        let expected = checked_counter_add(context.last_sequence, 1)?;
        match event.sequence.cmp(&expected) {
            Ordering::Less => {}
            Ordering::Equal => {
                view.apply(event);
                context.last_sequence = event.sequence;
                applied = true;
            }
            Ordering::Greater => {
                return Err(PersistenceError::SequenceGap {
                    expected,
                    found: event.sequence,
                });
            }
        }
    }
    Ok(applied)
}

#[async_trait]
impl<R, V, A> EventHandler<A> for ViewProjection<R, V, A>
where
    R: ViewRepository<V, A>,
    V: View<A>,
    A: Aggregate,
{
    /// The name of the view, [`View::NAME`]: what the processor's failure reports name.
    fn name(&self) -> String {
        V::NAME.to_owned()
    }

    async fn handle(&self, view_id: &str, events: &[EventEnvelope<A>]) -> Result<(), PersistenceError> {
        self.apply_events(view_id, events)
            .await
            .inspect_err(|error| self.notify_observer(error))
    }
}

#[async_trait]
impl<R, V, A> RebuildableProjection<A> for ViewProjection<R, V, A>
where
    R: ViewRepository<V, A>,
    V: View<A>,
    A: Aggregate,
{
    async fn rebuild(&self, view_id: &str, history: &[EventEnvelope<A>], prefix: usize) -> Result<(), PersistenceError> {
        self.replace(view_id, history, prefix)
            .await
            .inspect_err(|error| self.notify_observer(error))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::command::CommandId;
    use crate::{
        journal::store::tests::{Counter, CounterEvent},
        memory::view_repository::MemoryViewRepository,
        view::repository::StoredView,
    };
    use chrono::{SubsecRound, Utc};
    use serde::{Deserialize, Serialize, Serializer, ser::SerializeStruct};
    use std::{ops::RangeInclusive, sync::Mutex};

    /// The sequences applied, in order: equal to `1..=n` exactly when the document is a contiguous prefix.
    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Projection(Vec<usize>);
    impl View<Counter> for Projection {
        const NAME: &'static str = "halls";
        fn apply(&mut self, event: &EventEnvelope<Counter>) {
            self.0.push(event.sequence);
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum Failure {
        /// Every load fails.
        Load,
        /// Every write conflicts.
        Update,
        /// The first write conflicts because another writer saved the prefix `1..=winner` meanwhile.
        ConflictOnce { winner: usize },
        /// The write lands, then the reply is lost.
        ReplyLost,
    }

    /// A repository with the version rules of the real ones, a call log and one scripted failure.
    #[derive(Default)]
    struct Repository {
        saved: Mutex<Option<(Projection, ViewMeta)>>,
        calls: Mutex<Vec<String>>,
        failure: Mutex<Option<Failure>>,
    }
    impl Repository {
        fn seeded(id: &str, view: Projection, version: i64, last_sequence: usize) -> Arc<Self> {
            let repository = Self::default();
            *repository.saved.lock().unwrap() = Some((view, ViewMeta::new(id.into(), version, last_sequence)));
            Arc::new(repository)
        }
        fn fail(self: &Arc<Self>, failure: Failure) -> Arc<Self> {
            *self.failure.lock().unwrap() = Some(failure);
            self.clone()
        }
        fn saved(&self) -> (Projection, ViewMeta) {
            self.saved.lock().unwrap().clone().expect("a saved document")
        }
        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }
    impl ViewRepository<Projection, Counter> for Repository {
        async fn load(&self, _: &str) -> Result<Option<Projection>, PersistenceError> {
            panic!("ViewProjection must retain the version with load_stored")
        }
        async fn load_stored(&self, id: &str) -> Result<Option<StoredView<Projection>>, PersistenceError> {
            self.calls.lock().unwrap().push(format!("load:{id}"));
            if *self.failure.lock().unwrap() == Some(Failure::Load) {
                return Err(PersistenceError::Connection("load failed".into()));
            }
            Ok(self.saved.lock().unwrap().clone().map(|(view, context)| StoredView {
                id: context.id,
                revision: context.revision,
                last_sequence: context.last_sequence,
                view,
            }))
        }
        async fn update_view(&self, view: Projection, context: ViewMeta) -> Result<(), PersistenceError> {
            self.calls.lock().unwrap().push(format!(
                "update:{}:{}:{}",
                context.id, context.revision, context.last_sequence
            ));
            let failure = *self.failure.lock().unwrap();
            match failure {
                Some(Failure::ConflictOnce { winner }) => {
                    *self.failure.lock().unwrap() = None;
                    *self.saved.lock().unwrap() = Some((
                        Projection((1..=winner).collect()),
                        ViewMeta::new(context.id, context.revision + 1, winner),
                    ));
                    Err(PersistenceError::Conflict)
                }
                Some(Failure::Update) => Err(PersistenceError::Conflict),
                _ => {
                    *self.saved.lock().unwrap() =
                        Some((view, ViewMeta::new(context.id, context.revision + 1, context.last_sequence)));
                    match failure {
                        Some(Failure::ReplyLost) => Err(PersistenceError::Connection("reply lost after view write".into())),
                        _ => Ok(()),
                    }
                }
            }
        }
        async fn list(&self) -> Result<Vec<StoredView<Projection>>, PersistenceError> {
            panic!("ViewProjection never lists the documents")
        }
        async fn range(&self, _: &str, _: &str) -> Result<Vec<StoredView<Projection>>, PersistenceError> {
            panic!("ViewProjection never lists the documents")
        }
        async fn load_meta(&self, id: &str) -> Result<Option<ViewMeta>, PersistenceError> {
            self.calls.lock().unwrap().push(format!("load:{id}"));
            if *self.failure.lock().unwrap() == Some(Failure::Load) {
                return Err(PersistenceError::Connection("load failed".into()));
            }
            Ok(self.saved.lock().unwrap().clone().map(|(_, context)| context))
        }
    }
    fn event(sequence: usize) -> EventEnvelope<Counter> {
        EventEnvelope {
            aggregate_id: "source".into(),
            sequence,
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now().trunc_subsecs(6),
            payload: CounterEvent::Incremented,
            metadata: Default::default(),
        }
    }
    fn events(range: RangeInclusive<usize>) -> Vec<EventEnvelope<Counter>> {
        range.map(event).collect()
    }
    fn prefix(range: RangeInclusive<usize>) -> Projection {
        Projection(range.collect())
    }
    fn context(version: i64, last_sequence: usize) -> ViewMeta {
        ViewMeta::new("view".into(), version, last_sequence)
    }

    #[test]
    fn a_projection_is_named_after_its_view() {
        let projection = ViewProjection::<_, Projection, Counter>::new(Arc::new(Repository::default()));
        assert_eq!(projection.name(), "halls");
        assert_eq!(
            format!("{projection:?}"),
            r#"ViewProjection { view: "halls", max_attempts: 16, error_observer: false, .. }"#
        );
    }

    #[tokio::test]
    async fn a_new_document_starts_at_sequence_one_and_grows_in_batch_order() {
        let repo = Arc::new(Repository::default());
        let projection = ViewProjection::new(repo.clone());
        assert_eq!(projection.load("view").await.unwrap(), None);
        projection.handle("view", &events(1..=3)).await.unwrap();
        assert_eq!(projection.load("view").await.unwrap(), Some(prefix(1..=3)));
        projection.handle("view", &events(4..=4)).await.unwrap();
        assert_eq!(repo.saved(), (prefix(1..=4), context(2, 4)));
        assert_eq!(
            repo.calls(),
            [
                "load:view",
                "load:view",
                "update:view:0:3",
                "load:view",
                "load:view",
                "update:view:1:4"
            ]
        );
    }

    #[tokio::test]
    async fn a_new_document_refuses_a_batch_that_does_not_start_at_one() {
        let repo = Arc::new(Repository::default());
        let projection = ViewProjection::new(repo.clone());
        assert!(matches!(
            projection.handle("view", &events(2..=3)).await,
            Err(PersistenceError::SequenceGap { expected: 1, found: 2 })
        ));
        assert!(repo.saved.lock().unwrap().is_none());
        assert_eq!(repo.calls(), ["load:view"]);
    }

    #[tokio::test]
    async fn an_already_applied_batch_writes_nothing() {
        let repo = Repository::seeded("view", prefix(1..=5), 3, 5);
        let projection = ViewProjection::new(repo.clone());
        for batch in [events(1..=5), events(3..=5), events(5..=5), Vec::new()] {
            projection.handle("view", &batch).await.unwrap();
        }
        assert_eq!(repo.saved(), (prefix(1..=5), context(3, 5)));
        assert_eq!(repo.calls(), ["load:view"; 4]);
    }

    #[tokio::test]
    async fn a_batch_overlapping_the_document_applies_only_the_new_tail() {
        let repo = Repository::seeded("view", prefix(1..=5), 3, 5);
        let projection = ViewProjection::new(repo.clone());
        projection.handle("view", &events(3..=7)).await.unwrap();
        assert_eq!(repo.saved(), (prefix(1..=7), context(4, 7)));
        assert_eq!(repo.calls(), ["load:view", "update:view:3:7"]);
    }

    #[tokio::test]
    async fn a_gap_fails_without_writing() {
        let repo = Repository::seeded("view", prefix(1..=5), 3, 5);
        let errors = Arc::new(Mutex::new(Vec::new()));
        let projection = ViewProjection::new(repo.clone()).with_error_observer(Box::new({
            let errors = errors.clone();
            move |e| errors.lock().unwrap().push(e.to_string())
        }));
        assert!(matches!(
            projection.handle("view", &events(7..=8)).await,
            Err(PersistenceError::SequenceGap { expected: 6, found: 7 })
        ));
        assert_eq!(repo.saved(), (prefix(1..=5), context(3, 5)));
        assert_eq!(repo.calls(), ["load:view"]);
        assert_eq!(*errors.lock().unwrap(), ["sequence gap: expected event 6, found 7"]);
    }

    #[tokio::test]
    async fn a_gap_inside_the_batch_writes_nothing() {
        let repo = Repository::seeded("view", prefix(1..=5), 3, 5);
        let projection = ViewProjection::new(repo.clone());
        assert!(matches!(
            projection.handle("view", &[event(6), event(8), event(9)]).await,
            Err(PersistenceError::SequenceGap { expected: 7, found: 8 })
        ));
        assert_eq!(repo.saved(), (prefix(1..=5), context(3, 5)));
        assert_eq!(repo.calls(), ["load:view"]);
    }

    #[tokio::test]
    async fn a_version_conflict_rereads_and_skips_what_the_winner_applied() {
        // The winner applied part of the batch: the retry writes the tail.
        let repo = Repository::seeded("view", prefix(1..=7), 1, 7).fail(Failure::ConflictOnce { winner: 8 });
        ViewProjection::new(repo.clone())
            .handle("view", &events(8..=9))
            .await
            .unwrap();
        assert_eq!(repo.saved(), (prefix(1..=9), context(3, 9)));
        assert_eq!(repo.calls(), ["load:view", "update:view:1:9", "load:view", "update:view:2:9"]);

        // The winner applied the whole batch: the retry writes nothing.
        let repo = Repository::seeded("view", prefix(1..=7), 1, 7).fail(Failure::ConflictOnce { winner: 9 });
        ViewProjection::new(repo.clone())
            .handle("view", &events(8..=9))
            .await
            .unwrap();
        assert_eq!(repo.saved(), (prefix(1..=9), context(2, 9)));
        assert_eq!(repo.calls(), ["load:view", "update:view:1:9", "load:view"]);
    }

    #[tokio::test]
    async fn a_document_at_the_sequence_limit_cannot_grow() {
        let repo = Repository::seeded("view", Projection(vec![]), 1, usize::MAX);
        assert!(matches!(
            ViewProjection::new(repo.clone()).handle("view", &events(1..=1)).await,
            Err(PersistenceError::Unexpected(_))
        ));
        assert_eq!(repo.calls(), ["load:view"]);
    }

    #[tokio::test]
    async fn failures_are_reported_once_and_never_save_partial_views() {
        for handler in [false, true] {
            for failure in [Failure::Load, Failure::Update] {
                let repo = Repository::seeded("stored-context", prefix(1..=7), 9, 7).fail(failure);
                let mut projection = ViewProjection::new(repo.clone()).with_max_attempts(NonZeroUsize::new(3).unwrap());
                let errors = Arc::new(Mutex::new(Vec::new()));
                if handler {
                    let errors = errors.clone();
                    projection = projection.with_error_observer(Box::new(move |e| errors.lock().unwrap().push(e.to_string())));
                }
                assert!(projection.handle("requested-view", &events(8..=9)).await.is_err());
                assert_eq!(repo.saved(), (prefix(1..=7), ViewMeta::new("stored-context".into(), 9, 7)));
                assert_eq!(errors.lock().unwrap().len(), usize::from(handler));
                assert_eq!(
                    repo.calls(),
                    if failure == Failure::Load {
                        vec!["load:requested-view"]
                    } else {
                        ["load:requested-view", "update:stored-context:9:9"].repeat(3)
                    }
                );
            }
        }
    }

    #[tokio::test]
    async fn load_failure_returns_error_with_or_without_handler() {
        for handler in [false, true] {
            let repo = Arc::new(Repository::default()).fail(Failure::Load);
            let mut projection = ViewProjection::<_, Projection, Counter>::new(repo);
            let errors = Arc::new(Mutex::new(Vec::new()));
            if handler {
                let errors = errors.clone();
                projection = projection.with_error_observer(Box::new(move |e| errors.lock().unwrap().push(e.to_string())));
            }
            assert!(matches!(
                projection.load("missing").await,
                Err(PersistenceError::Connection(_))
            ));
            assert_eq!(*errors.lock().unwrap(), if handler { vec!["load failed"] } else { vec![] });
        }
    }

    #[tokio::test]
    async fn default_limit_is_sixteen_including_first_attempt() {
        let repo = Arc::new(Repository::default()).fail(Failure::Update);
        assert!(matches!(
            ViewProjection::new(repo.clone()).handle("view", &events(1..=1)).await,
            Err(PersistenceError::Conflict)
        ));
        assert_eq!(repo.calls(), ["load:view", "update:view:0:1"].repeat(16));
        assert!(repo.saved.lock().unwrap().is_none());
    }

    #[tokio::test]
    async fn a_technical_error_after_a_real_view_write_is_never_retried() {
        let repo = Arc::new(Repository::default()).fail(Failure::ReplyLost);
        assert!(matches!(
            ViewProjection::new(repo.clone()).handle("view", &events(1..=2)).await,
            Err(PersistenceError::Connection(_))
        ));
        assert_eq!(repo.saved(), (prefix(1..=2), context(1, 2)));
        assert_eq!(repo.calls(), ["load:view", "update:view:0:2"]);
    }

    mod rebuild {
        use super::*;

        #[tokio::test]
        async fn a_rebuild_replaces_a_document_of_any_version_with_the_fold_of_the_history() {
            let repo = Repository::seeded("view", prefix(1..=3), 7, 3);
            ViewProjection::new(repo.clone())
                .rebuild("view", &events(1..=5), 5)
                .await
                .unwrap();
            assert_eq!(repo.saved(), (prefix(1..=5), context(8, 5)));
            assert_eq!(repo.calls(), ["load:view", "update:view:7:5"]);
            // A missing document is created from the history.
            let repo = Arc::new(Repository::default());
            ViewProjection::new(repo.clone())
                .rebuild("view", &events(1..=2), 2)
                .await
                .unwrap();
            assert_eq!(repo.saved(), (prefix(1..=2), context(1, 2)));
        }

        /// The view of the present release reads `items`; one marked `old` is written as the previous release wrote
        /// it, `{"sum": …}`: a document of another shape.
        #[derive(Debug, Default, PartialEq, Deserialize)]
        struct Shaped {
            items: Vec<usize>,
            #[serde(skip)]
            old: bool,
        }
        impl Serialize for Shaped {
            fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                let mut document = serializer.serialize_struct("Shaped", 1)?;
                document.serialize_field(if self.old { "sum" } else { "items" }, &self.items)?;
                document.end()
            }
        }
        impl View<Counter> for Shaped {
            const NAME: &'static str = "shaped";
            fn apply(&mut self, event: &EventEnvelope<Counter>) {
                self.items.push(event.sequence);
            }
        }

        /// A view with a defect: it writes `sum` and reads `items`, so no document it writes reads back.
        #[derive(Debug, Default, Serialize, Deserialize)]
        struct Unreadable {
            #[serde(rename(serialize = "sum", deserialize = "items"))]
            items: Vec<usize>,
        }
        impl View<Counter> for Unreadable {
            const NAME: &'static str = "unreadable";
            fn apply(&mut self, event: &EventEnvelope<Counter>) {
                self.items.push(event.sequence);
            }
        }

        #[tokio::test]
        async fn a_rebuild_replaces_a_document_it_cannot_decode() {
            let repository = Arc::new(MemoryViewRepository::<Shaped, Counter>::default());
            repository
                .put(
                    "view",
                    7,
                    3,
                    &Shaped {
                        items: vec![1, 2, 3],
                        old: true,
                    },
                )
                .unwrap();
            assert!(matches!(
                repository.load("view").await,
                Err(PersistenceError::Deserialization(_))
            ));
            ViewProjection::new(repository.clone())
                .rebuild("view", &events(1..=5), 5)
                .await
                .unwrap();
            assert_eq!(
                repository.load_stored("view").await.unwrap(),
                Some(StoredView {
                    id: "view".into(),
                    revision: 8,
                    last_sequence: 5,
                    view: Shaped {
                        items: vec![1, 2, 3, 4, 5],
                        old: false
                    },
                })
            );
        }

        #[tokio::test]
        async fn a_rebuild_does_not_write_a_document_the_view_does_not_read_back() {
            let repository = Arc::new(MemoryViewRepository::<Unreadable, Counter>::default());
            let projection = ViewProjection::new(repository.clone());
            let refused = projection.rebuild("view", &events(1..=2), 2).await;
            assert!(matches!(
                refused,
                Err(PersistenceError::Deserialization(ref error))
                    if error.to_string().starts_with("the view does not read back the document it writes")
            ));
            assert_eq!(repository.load_meta("view").await.unwrap(), None, "no document was written");
            repository.put("view", 4, 1, &Unreadable { items: vec![1] }).unwrap();
            assert!(matches!(
                projection.rebuild("view", &events(1..=2), 2).await,
                Err(PersistenceError::Deserialization(_))
            ));
            assert_eq!(
                repository.load_meta("view").await.unwrap(),
                Some(ViewMeta::new("view".into(), 4, 1)),
                "the document and its revision are as they were"
            );
        }

        #[tokio::test]
        async fn a_paced_rebuild_starts_the_document_at_the_first_event() {
            let repo = Repository::seeded("view", prefix(1..=3), 7, 3);
            ViewProjection::new(repo.clone())
                .rebuild("view", &events(1..=5), 1)
                .await
                .unwrap();
            assert_eq!(repo.saved(), (prefix(1..=1), context(8, 1)));
        }

        #[tokio::test]
        async fn an_empty_history_rebuilds_nothing_and_a_prefix_outside_the_history_is_refused() {
            let repo = Repository::seeded("view", prefix(1..=3), 7, 3);
            let projection = ViewProjection::new(repo.clone());
            projection.rebuild("view", &[], 1).await.unwrap();
            for bound in [0, 6] {
                assert!(matches!(
                    projection.rebuild("view", &events(1..=5), bound).await,
                    Err(PersistenceError::Unexpected(_))
                ));
            }
            assert!(repo.calls().is_empty());
            assert_eq!(repo.saved(), (prefix(1..=3), context(7, 3)));
        }

        #[tokio::test]
        async fn a_document_ahead_of_the_history_is_refused_without_a_write() {
            let repo = Repository::seeded("view", prefix(1..=7), 2, 7);
            assert!(matches!(
                ViewProjection::new(repo.clone()).rebuild("view", &events(1..=5), 5).await,
                Err(PersistenceError::Conflict)
            ));
            assert_eq!(repo.calls(), ["load:view"]);
            assert_eq!(repo.saved(), (prefix(1..=7), context(2, 7)));
            // The document moved ahead between the first attempt and the retry of its conflict.
            let repo = Repository::seeded("view", prefix(1..=3), 1, 3).fail(Failure::ConflictOnce { winner: 6 });
            assert!(matches!(
                ViewProjection::new(repo.clone()).rebuild("view", &events(1..=5), 5).await,
                Err(PersistenceError::Conflict)
            ));
            assert_eq!(repo.calls(), ["load:view", "update:view:1:5", "load:view"]);
            assert_eq!(repo.saved(), (prefix(1..=6), context(2, 6)), "the winner's document stays");
        }

        #[tokio::test]
        async fn a_conflict_with_an_older_document_is_retried_and_a_gap_in_the_history_writes_nothing() {
            // The winner wrote a shorter prefix: the retry replaces it.
            let repo = Repository::seeded("view", prefix(1..=3), 1, 3).fail(Failure::ConflictOnce { winner: 4 });
            ViewProjection::new(repo.clone())
                .rebuild("view", &events(1..=5), 5)
                .await
                .unwrap();
            assert_eq!(repo.saved(), (prefix(1..=5), context(3, 5)));
            assert_eq!(repo.calls(), ["load:view", "update:view:1:5", "load:view", "update:view:2:5"]);
            let repo = Repository::seeded("view", prefix(1..=3), 1, 3).fail(Failure::Update);
            let errors = Arc::new(Mutex::new(Vec::new()));
            let projection = ViewProjection::new(repo.clone())
                .with_max_attempts(NonZeroUsize::new(2).unwrap())
                .with_error_observer(Box::new({
                    let errors = errors.clone();
                    move |e| errors.lock().unwrap().push(e.to_string())
                }));
            assert!(matches!(
                projection.rebuild("view", &events(1..=5), 5).await,
                Err(PersistenceError::Conflict)
            ));
            assert_eq!(repo.calls(), ["load:view", "update:view:1:5"].repeat(2));
            assert!(matches!(
                projection.rebuild("view", &[event(1), event(2), event(4)], 3).await,
                Err(PersistenceError::SequenceGap { expected: 3, found: 4 })
            ));
            assert_eq!(
                *errors.lock().unwrap(),
                ["conflict with a concurrent write", "sequence gap: expected event 3, found 4"]
            );
            assert_eq!(repo.saved(), (prefix(1..=3), context(1, 3)));
        }

        #[tokio::test]
        async fn a_shared_projection_rebuilds_like_the_one_instance() {
            let repo = Repository::seeded("view", prefix(1..=3), 7, 3);
            let shared: Arc<dyn RebuildableProjection<Counter>> = Arc::new(ViewProjection::new(repo.clone()));
            let boxed: Box<dyn RebuildableProjection<Counter>> = Box::new(shared.clone());
            assert_eq!(boxed.name(), "halls");
            boxed.rebuild("view", &events(1..=4), 4).await.unwrap();
            assert_eq!(repo.saved(), (prefix(1..=4), context(8, 4)));
        }
    }

    mod model {
        use super::*;
        use crate::journal::serialized_event::tests::property_config;
        use crate::memory::view_repository::MemoryViewRepository;
        use proptest::prelude::*;

        /// One delivery: `len` consecutive sequences starting `offset` away from the next expected event,
        /// with the event at index `hole` left out when there is one.
        #[derive(Clone, Debug)]
        struct Batch {
            offset: i64,
            len: usize,
            hole: Option<usize>,
        }

        fn batch() -> impl Strategy<Value = Batch> {
            (-3i64..=3, 1usize..=4, proptest::option::weighted(0.2, 0usize..4)).prop_map(|(offset, len, hole)| Batch {
                offset,
                len,
                hole,
            })
        }

        /// Replays the batches against the model "the applied sequences are `1..=applied`" and checks the
        /// stored document after every delivery: same prefix, same `last_sequence`, one version per write.
        async fn check(batches: Vec<Batch>) -> Result<(), TestCaseError> {
            let repository = MemoryViewRepository::<Projection, Counter>::default();
            let projection = ViewProjection::new(Arc::new(repository.clone()));
            let (mut applied, mut version) = (0usize, 0i64);
            for batch in batches {
                let start = usize::try_from((i64::try_from(applied).unwrap() + 1 + batch.offset).max(1)).unwrap();
                let mut sequences: Vec<usize> = (start..start + batch.len).collect();
                if let Some(hole) = batch.hole
                    && sequences.len() > 1
                    && hole < sequences.len()
                {
                    sequences.remove(hole);
                }
                let (mut next, mut gap) = (applied, None);
                for &sequence in &sequences {
                    if sequence <= next {
                        continue;
                    }
                    if sequence == next + 1 {
                        next += 1;
                    } else {
                        gap = Some((next + 1, sequence));
                        break;
                    }
                }
                let delivered: Vec<_> = sequences.iter().copied().map(event).collect();
                let result = projection.handle("view", &delivered).await;
                match gap {
                    Some((expected, found)) => prop_assert!(
                        matches!(result, Err(PersistenceError::SequenceGap { expected: e, found: f }) if e == expected && f == found),
                        "{sequences:?} after {applied}: {result:?}"
                    ),
                    None => {
                        prop_assert!(result.is_ok(), "{sequences:?} after {applied}: {result:?}");
                        if next > applied {
                            version += 1;
                            applied = next;
                        }
                    }
                }
                match repository.load_stored("view").await.unwrap() {
                    None => prop_assert_eq!((applied, version), (0, 0)),
                    Some(stored) => {
                        prop_assert_eq!(stored.view.0, (1..=applied).collect::<Vec<_>>());
                        prop_assert_eq!((stored.revision, stored.last_sequence), (version, applied));
                    }
                }
            }
            Ok(())
        }

        proptest! {
            #![proptest_config(proptest::test_runner::Config { cases: 256, ..property_config() })]
            #[test]
            fn property_view_documents_stay_a_contiguous_prefix(batches in proptest::collection::vec(batch(), 1..40)) {
                let runtime = tokio::runtime::Builder::new_current_thread().build().unwrap();
                runtime.block_on(check(batches))?;
            }
        }
    }
}

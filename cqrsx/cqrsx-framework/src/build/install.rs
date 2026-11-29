//! The components of a framework installed over its stores: an executor per aggregate type, a processor per view.
use super::BuildError;
use crate::{
    Cqrsx,
    module::{ObservedProcessor, ProjectionObserverFactory},
    settings::Settings,
    stores::JournalExecutor,
    views::{HistoryJournal, JournalLag, ViewRegistry},
};
use cqrsx_core::{
    command::{
        executor::StoreCommandExecutor,
        locks::LockLimits,
        observer::{AnyCommandObserver, AnyCommandReport, CommandObserver, CommandReport},
        retry::AggregateConflictRetryPolicy,
    },
    domain::{aggregate::Aggregate, command::Command, rejection::Rejection},
    journal::{AggregateStore, repository::EventRepository, wakeup::CommitWakeup},
    mutex::get_mut,
    projection::{
        RebuildableProjection, checkpoint::CheckpointStore, processor::ProjectionProcessor, runtime::ProjectionRuntime,
    },
    reactions::{Reactions, ReactionsPlanner},
    view::{View, projection::ViewProjection, repository::ViewRepository},
};
use std::{
    any::TypeId,
    collections::HashMap,
    sync::{Arc, Mutex},
};

impl Cqrsx {
    /// Installs the executor of `A` over the framework's journal, with the rules its module registered: one per aggregate
    /// type, shared by the entry points (`execute`) and the commands of the task handlers (`TaskCommand`).
    pub(crate) fn install_aggregate<A>(&mut self, rules: A::Rules) -> Result<(), BuildError>
    where
        A: Reactions + Clone + 'static,
        A::Command: Command + Clone,
        A::Rejection: Rejection + Send + 'static,
    {
        let settings = &self.settings;
        let parts = ExecutorParts::<A> {
            rules,
            conflict_retry: settings.conflict_retry(),
            lock_limits: settings.lock_limits(),
            planner: ReactionsPlanner::<A>::new(self.policies.clone()),
            wakeup: wakeup::<A>(&mut self.wakeups),
            observer: self.command_observer::<A>(),
        };
        let executor = self.stores.executor::<A>(settings.snapshot_every(), parts);
        let executor = Arc::new(executor);
        let executors = self.executors.clone().register::<A, _>(executor.clone());
        self.executors = executors.map_err(|twice| BuildError::AggregateTwice(twice.0))?;
        self.journal_executors.insert(TypeId::of::<A>(), executor);
        Ok(())
    }

    /// The observer of every command, as the observer of the commands of `A`.
    fn command_observer<A: Aggregate>(&self) -> Option<Arc<dyn CommandObserver<A>>>
    where
        A::Command: Command,
        A::Rejection: Rejection,
    {
        let observer = self.command_observer.clone()?;
        Some(Arc::new(AnyObserverAdapter(observer)))
    }

    /// Installs the processor of `V` over the framework's journal and checkpoints, and the repository of its documents,
    /// which the queries read.
    pub(crate) fn install_view<V: View<A> + PartialEq + 'static, A: Aggregate + 'static>(&mut self) -> Result<(), BuildError> {
        let parts = ViewParts {
            settings: &self.settings,
            owner: &self.owner,
            projection_observer: &self.projection_observer,
            wakeups: &mut self.wakeups,
            processors: &mut self.processors,
            views: &mut self.views,
        };
        self.stores.install_view::<V, A>(parts)
    }

    /// The executor of `A`, if a module registered the aggregate type.
    pub(crate) fn executor_of<A: Aggregate + 'static>(&self) -> Option<&JournalExecutor<A>> {
        self.journal_executors
            .get(&TypeId::of::<A>())?
            .downcast_ref::<JournalExecutor<A>>()
    }
}

/// The wake-up of the processors of `A` in `wakeups`, shared by its executor.
fn wakeup<A: 'static>(wakeups: &mut HashMap<TypeId, CommitWakeup>) -> CommitWakeup {
    wakeups.entry(TypeId::of::<A>()).or_default().clone()
}

/// The observer of every command as the observer of the commands of one aggregate type.
struct AnyObserverAdapter(Arc<dyn AnyCommandObserver>);

impl<A: Aggregate> CommandObserver<A> for AnyObserverAdapter
where
    A::Command: Command,
    A::Rejection: Rejection,
{
    fn observe(&self, report: &CommandReport<'_, A>) {
        self.0.observe(&AnyCommandReport::of(report));
    }
}

/// What the executor of one aggregate type is made of apart from its store: the journal builds the store of the variant
/// it keeps and hands it to [`over`](Self::over).
pub(crate) struct ExecutorParts<A: Reactions> {
    pub(crate) rules: A::Rules,
    pub(crate) conflict_retry: AggregateConflictRetryPolicy,
    pub(crate) lock_limits: LockLimits,
    pub(crate) planner: ReactionsPlanner<A>,
    pub(crate) wakeup: CommitWakeup,
    pub(crate) observer: Option<Arc<dyn CommandObserver<A>>>,
}

impl<A> ExecutorParts<A>
where
    A: Reactions + 'static,
    A::Command: Command + Clone,
    A::Rejection: Rejection,
{
    /// The executor of `A` over `store` as every store builds it: the settings' conflict retry and lock limits, the
    /// reactions with the policies, the wake-up of the processors of `A`, the observer of every command.
    pub(crate) fn over<S: AggregateStore<A>>(self, store: S) -> StoreCommandExecutor<A, S> {
        let executor = StoreCommandExecutor::new(store, self.rules, self.conflict_retry, self.lock_limits)
            .with_task_planner(self.planner)
            .with_commit_wakeup(self.wakeup);
        match self.observer {
            Some(observer) => executor.with_observer(observer),
            None => executor,
        }
    }
}

/// What the registration of a view takes from the framework: borrows of its fields, so that the journal, which the
/// installation borrows too, stays apart from them.
#[cfg_attr(
    not(any(feature = "test-utils", feature = "projections-postgres", feature = "projections-mongodb")),
    expect(dead_code, reason = "only a view store installs a view: its parts are read there")
)]
pub(crate) struct ViewParts<'a> {
    pub(crate) settings: &'a Settings,
    /// This node: the owner of the processors' checkpoints.
    pub(crate) owner: &'a str,
    pub(crate) projection_observer: &'a Option<ProjectionObserverFactory>,
    pub(crate) wakeups: &'a mut HashMap<TypeId, CommitWakeup>,
    pub(crate) processors: &'a mut Mutex<ProjectionRuntime>,
    pub(crate) views: &'a mut ViewRegistry,
}

#[cfg_attr(
    not(any(feature = "test-utils", feature = "projections-postgres", feature = "projections-mongodb")),
    expect(dead_code, reason = "only a view store registers a view")
)]
impl ViewParts<'_> {
    /// The processor of `V` over `feed` and `checkpoints` into `documents`, and the view's queries and operations: its
    /// checkpoint rows are read and requested through `checkpoints`, its documents verified against `history_journal`, its lag
    /// counted on `lag_journal`.
    pub(crate) fn register<V, A, R, C, D, H, K>(
        mut self,
        feed: Arc<R>,
        checkpoints: Arc<C>,
        documents: Arc<D>,
        history_journal: H,
        lag_journal: K,
    ) where
        V: View<A> + PartialEq + 'static,
        A: Aggregate + 'static,
        R: EventRepository + 'static,
        C: CheckpointStore + 'static,
        D: ViewRepository<V, A> + 'static,
        H: HistoryJournal + 'static,
        K: JournalLag + 'static,
    {
        let processor = self.processor::<V, A, _, _, _>(feed, checkpoints.clone(), documents.clone());
        let processors = get_mut(self.processors, "framework processors");
        *processors = std::mem::take(processors).with_processor(processor);
        self.views
            .register::<V, A, _, _, _, _>(documents, checkpoints, history_journal, lag_journal);
    }

    /// The processor of `V` as every store builds it: the settings' configuration, this node as the owner, the wake-up of
    /// `A`, the observer of every processor.
    fn processor<V, A, R, C, D>(
        &mut self,
        journal: Arc<R>,
        checkpoints: Arc<C>,
        documents: Arc<D>,
    ) -> ProjectionProcessor<A, R, C>
    where
        V: View<A> + 'static,
        A: Aggregate + 'static,
        R: EventRepository + 'static,
        C: CheckpointStore + 'static,
        D: ViewRepository<V, A> + 'static,
    {
        let projection: Arc<dyn RebuildableProjection<A>> = Arc::new(ViewProjection::new(documents));
        let processor = ProjectionProcessor::new(V::NAME, journal, checkpoints, projection, self.settings.processor())
            .with_commit_wakeup(wakeup::<A>(self.wakeups))
            .with_owner(self.owner.to_owned());
        match self.projection_observer {
            Some(observers) => processor.with_observer(observers(ObservedProcessor {
                projection: V::NAME,
                node: self.owner,
            })),
            None => processor,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        memory::InMemory,
        module::Module,
        setup::{Setup, SetupError},
        test_support::*,
    };
    use cqrsx_core::{
        command::{metadata::CommandMetadata, observer::Outcome},
        memory::view_repository::MemoryViewRepository,
        projection::processor::{
            config::{DeliveryLimits, ProcessorConfig},
            observer::ProjectionObserver,
        },
        view::View,
        worker::runtime::config::TaskRuntimeConfig,
    };
    use std::{num::NonZeroUsize, time::Duration};

    fn view_parts(cqrsx: &mut Cqrsx) -> ViewParts<'_> {
        ViewParts {
            settings: &cqrsx.settings,
            owner: &cqrsx.owner,
            projection_observer: &cqrsx.projection_observer,
            wakeups: &mut cqrsx.wakeups,
            processors: &mut cqrsx.processors,
            views: &mut cqrsx.views,
        }
    }

    #[tokio::test]
    async fn a_processor_and_the_read_side_print_their_names() {
        let mut cqrsx = memory_builder().module(shows).build().await.unwrap();
        let checkpoints = Arc::new(cqrsx_core::memory::checkpoint_store::MemoryCheckpointStore::default());
        let documents = Arc::new(MemoryViewRepository::<Hall, Show>::default());
        let journal = Arc::new(cqrsx.stores.memory().unwrap().journal.clone());
        let processor = view_parts(&mut cqrsx).processor::<Hall, Show, _, _, _>(journal, checkpoints, documents);
        assert_eq!(
            format!("{processor:?}"),
            format!(
                "ProjectionProcessor {{ name: {:?}, aggregate_type: {:?}, owner: {:?}, upcasters: 0, config: {:?}, .. }}",
                Hall::NAME,
                Show::TYPE,
                cqrsx.owner,
                ProcessorConfig::default()
            )
        );
        let read_side = ProjectionRuntime::new().with_processor(processor);
        assert_eq!(
            format!("{read_side:?}"),
            format!("ProjectionRuntime {{ processors: [{:?}], .. }}", Hall::NAME)
        );
    }

    #[tokio::test]
    async fn the_framework_builds_every_executor_and_processor_with_its_settings() {
        let processor = ProcessorConfig::builder()
            .poll_interval(Duration::from_millis(300))
            .page_size(50)
            .lease(Duration::from_secs(30))
            .delivery_limits(DeliveryLimits::default())
            .build()
            .unwrap();
        let limits = LockLimits::try_new(Duration::from_millis(500), 7).unwrap();
        let retry = AggregateConflictRetryPolicy::try_new(5, Duration::from_millis(1), Duration::from_millis(2), 0.0).unwrap();
        let settings = Settings::try_new(NonZeroUsize::new(3).unwrap(), limits, processor, TaskRuntimeConfig::default())
            .unwrap()
            .with_conflict_retry(retry)
            .with_node_name("node-a");
        let defaults = memory_builder().module(shows).build().await.unwrap();
        let set = Cqrsx::with_settings(settings)
            .event_store(InMemory)
            .projections(InMemory)
            .module(shows)
            .build()
            .await
            .unwrap();
        let mut built = Vec::new();
        for mut cqrsx in [defaults, set] {
            let Some(JournalExecutor::Memory(executor)) = cqrsx.executor_of::<Show>() else {
                panic!("the executor of a framework in memory is the one in memory");
            };
            let (executor, store) = (format!("{executor:?}"), format!("{:?}", executor.store()));
            let checkpoints = Arc::new(cqrsx_core::memory::checkpoint_store::MemoryCheckpointStore::default());
            let documents = Arc::new(MemoryViewRepository::<Hall, Show>::default());
            let journal = Arc::new(cqrsx.stores.memory().unwrap().journal.clone());
            let processor = view_parts(&mut cqrsx).processor::<Hall, Show, _, _, _>(journal, checkpoints, documents);
            built.push((executor, store, format!("{processor:?}"), cqrsx.owner.clone()));
        }
        let executor = |retry: AggregateConflictRetryPolicy, limits: LockLimits| {
            format!("retry_policy: {retry:?}, lock_limits: {limits:?}, commit_wakeup: true, observer: false")
        };
        let printed = |owner: &str, config: ProcessorConfig| format!("owner: {owner:?}, upcasters: 0, config: {config:?}, ..");
        let [
            (defaults_executor, defaults_store, defaults_processor, defaults_owner),
            (set_executor, set_store, set_processor, set_owner),
        ] = &built[..]
        else {
            panic!("two frameworks were built");
        };
        assert!(
            defaults_executor.contains(&executor(AggregateConflictRetryPolicy::default(), LockLimits::default())),
            "the library's defaults: {defaults_executor}"
        );
        assert!(defaults_store.contains("snapshot_policy: Every(10)"), "{defaults_store}");
        assert!(
            defaults_processor.contains(&printed(defaults_owner, ProcessorConfig::default())),
            "{defaults_processor}"
        );
        assert!(
            set_executor.contains(&executor(retry, limits)),
            "the settings: {set_executor}"
        );
        assert!(set_store.contains("snapshot_policy: Every(3)"), "{set_store}");
        assert!(set_processor.contains(&printed(set_owner, processor)), "{set_processor}");
        assert_eq!(set_owner, "node-a");
        let named = Cqrsx::with_settings(Settings::default().with_node_name("node-a"));
        assert_eq!(named.assemble().unwrap().owner, "node-a");
        // The reactions plan with the budget of each task type's policy.
        let (cqrsx, _) = framework().await;
        let booked = cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        assert_eq!(booked.tasks[0].max_attempts().get(), 3, "the step's budget");
    }

    /// The projections it was asked to observe, with the node.
    #[derive(Default)]
    struct Observed(std::sync::Mutex<Vec<String>>);

    #[tokio::test]
    async fn the_observers_of_a_module_hear_every_command_and_every_processor() {
        let (log, observed) = (Arc::new(Log::default()), Arc::new(Observed::default()));
        let (feed, seen) = (log.clone(), observed.clone());
        let observers = move |_: &Setup| -> Result<Module, SetupError> {
            Ok(Module::new("feed").observe_commands(feed).observe_projections(
                move |processor: ObservedProcessor<'_>| -> Arc<dyn ProjectionObserver> {
                    seen.0
                        .lock()
                        .unwrap()
                        .push(format!("{}@{}", processor.projection, processor.node));
                    Arc::new(Silent)
                },
            ))
        };
        let node = Settings::default().with_node_name("node-a");
        let cqrsx = Cqrsx::with_settings(node)
            .event_store(InMemory)
            .projections(InMemory)
            .module(shows)
            .module(wallets)
            .module(observers)
            .build()
            .await
            .unwrap();
        assert_eq!(cqrsx.settings().node_name(), Some("node-a"));
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "fox"))
            .await
            .unwrap();
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1", "panda"))
            .await
            .unwrap_err();
        cqrsx.run_tasks().await.unwrap();
        let again = cqrsx
            .execute::<Wallet>(&"fox".into(), CommandId::generate(), Record { seat: "A1".into() })
            .await;
        assert_eq!(
            again.unwrap_err(),
            cqrsx_core::command::CommandError::Rejected(AlreadyRecorded)
        );
        assert_eq!(
            *log.0.lock().unwrap(),
            [
                r#"show Book [Label { name: "fan", value: "fox" }] accepted"#,
                r#"show Book [Label { name: "fan", value: "panda" }] seat_taken {}"#,
                "wallet Record [] accepted",
                "wallet Record [] already_recorded {}"
            ]
        );
        assert_eq!(*observed.0.lock().unwrap(), ["halls@node-a", "tickets@node-a"]);
    }

    /// I1: the observer of every command hears a repeated command id once, as a duplicate naming the event of the first
    /// run, and the aggregate's journal is not written again.
    #[tokio::test]
    async fn the_observer_of_every_command_hears_a_repeated_command_id_once_as_a_duplicate() {
        let log = Arc::new(Log::default());
        let feed = log.clone();
        let observers = move |_: &Setup| -> Result<Module, SetupError> { Ok(Module::new("feed").observe_commands(feed)) };
        let cqrsx = memory_builder().module(shows).module(observers).build().await.unwrap();
        let command_id = CommandId::generate();
        cqrsx
            .execute::<Show>(&"s-1".into(), command_id, book("A1", "fox"))
            .await
            .unwrap();
        assert_eq!(
            cqrsx
                .execute::<Show>(&"s-1".into(), command_id, book("A2", "fox"))
                .await
                .unwrap_err(),
            cqrsx_core::command::CommandError::Duplicate { sequence: 1 }
        );
        assert_eq!(
            *log.0.lock().unwrap(),
            [
                r#"show Book [Label { name: "fan", value: "fox" }] accepted"#,
                r#"show Book [Label { name: "fan", value: "fox" }] duplicate 1"#
            ]
        );
    }

    #[tokio::test]
    async fn the_observer_of_every_command_observes_the_commands_of_one_aggregate_type() {
        let log = Arc::new(Log::default());
        let feed = log.clone();
        let observers = move |_: &Setup| -> Result<Module, SetupError> {
            Ok(Module::new("feed")
                .observe_commands(feed)
                .observe_projections(|_| Arc::new(Silent)))
        };
        let cqrsx = memory_builder().module(shows).module(observers).build().await.unwrap();
        let observer = cqrsx.command_observer::<Show>().unwrap();
        let metadata = CommandMetadata::default();
        observer.observe(&CommandReport {
            aggregate_id: &"s-1".to_owned(),
            command_id: CommandId::generate(),
            command: &book("A1", "fox"),
            metadata: &metadata,
            outcome: Outcome::Accepted { tasks: &[] },
        });
        observer.observe(&CommandReport {
            aggregate_id: &"s-1".to_owned(),
            command_id: CommandId::generate(),
            command: &book("A2", "fox"),
            metadata: &metadata,
            outcome: Outcome::Unavailable,
        });
        assert_eq!(
            *log.0.lock().unwrap(),
            [
                r#"show Book [Label { name: "fan", value: "fox" }] accepted"#,
                r#"show Book [Label { name: "fan", value: "fox" }] other"#
            ]
        );
        let bare = memory_builder().module(shows).build().await.unwrap();
        assert!(bare.command_observer::<Show>().is_none() && bare.projection_observer.is_none());
    }
}

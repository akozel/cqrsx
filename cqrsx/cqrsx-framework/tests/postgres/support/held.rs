//! A node of a race that stands still where the test tells it: before its n-th load of an aggregate, lookup of a command
//! id or commit. The test lets other nodes write while it stands there and then lets it go, so every interleaving of a
//! race is made on purpose, with no sleep; every wait of the test has a timeout.
use super::*;
use cqrsx_core::{
    command::{
        CommandError, CommitReport, executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy,
    },
    journal::store::CommittedAggregate,
};
use tokio::{sync::Notify, task::JoinHandle};

/// A place where a held node stands still: before its `n`-th load, lookup or commit, counted from 1 over its life.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Pause {
    Load(usize),
    Lookup(usize),
    Commit(usize),
}

/// One pause: the node tells the test it stands there, then waits until the test lets it go.
#[derive(Default)]
struct Stop {
    reached: Notify,
    released: Notify,
}

/// The calls a held node made to its store.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct Counted {
    pub(crate) loads: usize,
    pub(crate) lookups: usize,
    pub(crate) commits: usize,
}

#[derive(Default)]
struct Counters {
    loads: AtomicUsize,
    lookups: AtomicUsize,
    commits: AtomicUsize,
}

/// The store of a held node: counts its calls, stands still at its pauses and delegates everything to the store over
/// the repository.
pub(crate) struct HeldStore<R: EventRepository, A: Aggregate> {
    inner: EventSourcedStore<R, A>,
    counters: Arc<Counters>,
    stops: Arc<HashMap<Pause, Stop>>,
}

impl<R: EventRepository, A: Aggregate> HeldStore<R, A> {
    async fn pass(&self, pause: Pause) {
        if let Some(stop) = self.stops.get(&pause) {
            stop.reached.notify_one();
            stop.released.notified().await;
        }
    }
}

impl<R: EventRepository, A: Aggregate> AggregateStore<A> for HeldStore<R, A> {
    type Context = CommittedAggregate<A>;

    async fn load_events(&self, id: &str) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        self.inner.load_events(id).await
    }

    async fn load_aggregate(&self, id: &str) -> Result<Self::Context, PersistenceError> {
        let number = self.counters.loads.fetch_add(1, Ordering::SeqCst) + 1;
        self.pass(Pause::Load(number)).await;
        self.inner.load_aggregate(id).await
    }

    async fn sequence_of_command(&self, id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
        let number = self.counters.lookups.fetch_add(1, Ordering::SeqCst) + 1;
        self.pass(Pause::Lookup(number)).await;
        self.inner.sequence_of_command(id, command_id).await
    }

    async fn commit(
        &self,
        events: Vec<A::Event>,
        context: Self::Context,
        stamp: EventStamp,
        tasks: &[NewTask],
    ) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        let number = self.counters.commits.fetch_add(1, Ordering::SeqCst) + 1;
        self.pass(Pause::Commit(number)).await;
        self.inner.commit(events, context, stamp, tasks).await
    }
}

/// The executor of a held node: its own locks, like a process of its own.
pub(crate) type HeldExecutor<R, A> = StoreCommandExecutor<A, HeldStore<R, A>>;

/// A node whose store stands still at the pauses it was given, and what its store counted.
pub(crate) struct Held<R: EventRepository, A: Aggregate> {
    executor: Arc<HeldExecutor<R, A>>,
    counters: Arc<Counters>,
    stops: Arc<HashMap<Pause, Stop>>,
}

impl<R: EventRepository + Clone + 'static, A: Aggregate + 'static> Held<R, A> {
    /// The node of `A` over `repository`, snapshots every `snapshot_every` events, with `attempts` attempts per command
    /// and no pause between them, standing still at `pauses`.
    pub(crate) fn new(repository: &R, snapshot_every: usize, attempts: usize, rules: A::Rules, pauses: &[Pause]) -> Self {
        let (counters, stops) = (
            Arc::new(Counters::default()),
            Arc::new(
                pauses
                    .iter()
                    .map(|pause| (*pause, Stop::default()))
                    .collect::<HashMap<_, _>>(),
            ),
        );
        let store = HeldStore {
            inner: EventSourcedStore::new(repository.clone())
                .with_snapshots(std::num::NonZeroUsize::new(snapshot_every).unwrap()),
            counters: counters.clone(),
            stops: stops.clone(),
        };
        let retry = AggregateConflictRetryPolicy::try_new(attempts, Duration::ZERO, Duration::ZERO, 0.0).unwrap();
        Self {
            executor: Arc::new(StoreCommandExecutor::new(store, rules, retry, LockLimits::default())),
            counters,
            stops,
        }
    }

    /// The same node, planning the tasks of every decision through `planner`.
    pub(crate) fn with_task_planner(self, planner: impl cqrsx_core::command::planner::TaskPlanner<A> + 'static) -> Self
    where
        A::Command: Clone,
    {
        let Ok(executor) = Arc::try_unwrap(self.executor) else {
            panic!("a node is given its planner before it runs a command");
        };
        Self {
            executor: Arc::new(executor.with_task_planner(planner)),
            ..self
        }
    }

    pub(crate) fn executor(&self) -> Arc<HeldExecutor<R, A>> {
        self.executor.clone()
    }

    /// Waits until the node stands at `pause`, at most ten seconds.
    pub(crate) async fn reached(&self, pause: Pause) {
        let stop = self.stops.get(&pause).expect("a pause the node was given");
        tokio::time::timeout(Duration::from_secs(10), stop.reached.notified())
            .await
            .unwrap_or_else(|_| panic!("the node reaches {pause:?} in time"));
    }

    /// Lets the node go on from `pause`, now or when it gets there.
    pub(crate) fn release(&self, pause: Pause) {
        self.stops
            .get(&pause)
            .expect("a pause the node was given")
            .released
            .notify_one();
    }

    pub(crate) fn calls(&self) -> Counted {
        let count = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
        Counted {
            loads: count(&self.counters.loads),
            lookups: count(&self.counters.lookups),
            commits: count(&self.counters.commits),
        }
    }
}

impl<R: EventRepository + Clone + 'static> Held<R, Ledger> {
    /// Runs `value` on the ledger `id` as the command `command_id`, on a task of its own.
    pub(crate) fn start(
        &self,
        id: &str,
        command_id: CommandId,
        value: i32,
    ) -> JoinHandle<Result<CommitReport<Ledger>, CommandError<Rejected>>> {
        let (executor, id) = (self.executor.clone(), id.to_owned());
        tokio::spawn(async move { executor.execute(&id, command_id, value).await })
    }
}

/// The end of a command started on a held node, at most ten seconds away.
pub(crate) async fn finished<T>(call: JoinHandle<T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), call)
        .await
        .expect("the command ends in time")
        .unwrap()
}

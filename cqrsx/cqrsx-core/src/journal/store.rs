use crate::{
    domain::{aggregate::Aggregate, command::CommandId, event::EventEnvelope},
    journal::{
        AggregateContext, AggregateStore, EventStamp, PersistenceError, decode_stored,
        repository::EventRepository,
        serialized_event::{SerializedEvent, deserialize_events, serialize_events},
        snapshot::SerializedSnapshot,
        upcaster::EventUpcaster,
    },
    task::NewTask,
};
use std::{fmt, marker::PhantomData, num::NonZeroUsize, sync::Arc};

#[derive(Clone, Copy, Debug, PartialEq)]
enum SnapshotPolicy {
    Disabled,
    /// A snapshot every this many events: never zero, so a commit never divides by it.
    Every(NonZeroUsize),
}

impl SnapshotPolicy {
    /// How many of the `num_events` new events the snapshot of this commit covers; 0 is no snapshot.
    ///
    /// The new events take the sequences after `current_sequence`. The snapshot ends at the last of them that is a
    /// multiple of the interval; the events after it wait for the next snapshot.
    fn snapshot_prefix_len(&self, current_sequence: usize, num_events: usize) -> usize {
        match self {
            Self::Disabled => 0,
            Self::Every(interval) => {
                let interval = interval.get();
                let to_first_multiple = interval - current_sequence % interval;
                match num_events.checked_sub(to_first_multiple) {
                    None => 0,
                    Some(past_first_multiple) => num_events - past_first_multiple % interval,
                }
            }
        }
    }
}

/// The aggregate store over an [`EventRepository`]: a load replays the aggregate's events, a commit appends the new
/// ones. [`with_snapshots`](Self::with_snapshots) adds a snapshot of the state every so many events, from which a load
/// starts; [`with_upcasters`](Self::with_upcasters) brings old versions of the events to their current form as they
/// are read. A clone shares the upcasters and clones the repository.
///
/// ```
/// # mod example {
/// # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::Events};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// # pub struct Counted;
/// # impl Events for Counted {
/// #     fn event_type(&self) -> &'static str { "counted" }
/// #     fn event_version(&self) -> &'static str { "1" }
/// # }
/// # #[derive(Debug, thiserror::Error)]
/// # #[error("never")]
/// # pub struct Never;
/// # #[derive(Debug, Default, Clone, Serialize, Deserialize)]
/// # pub struct Counter;
/// # impl Aggregate for Counter {
/// #     const TYPE: &'static str = "counter";
/// #     type Id = String;
/// #     type Command = ();
/// #     type Event = Counted;
/// #     type Rejection = Never;
/// #     type Rules = ();
/// #     fn apply(&mut self, _: Counted) {}
/// # }
/// # impl Decide<Counter> for () {
/// #     fn decide(self, _: &Counter, _: &()) -> Result<Counted, Never> { Ok(Counted) }
/// # }
/// # }
/// # use example::Counter;
/// use cqrsx_core::command::{executor::StoreCommandExecutor, locks::LockLimits, retry::AggregateConflictRetryPolicy};
/// use cqrsx_core::journal::store::EventSourcedStore;
/// use cqrsx_core::memory::event_repository::MemoryEventRepository;
/// use std::num::NonZeroUsize;
///
/// const SNAPSHOT_EVERY: NonZeroUsize = NonZeroUsize::new(100).unwrap();
/// let store = EventSourcedStore::<_, Counter>::new(MemoryEventRepository::default()).with_snapshots(SNAPSHOT_EVERY);
/// let executor = StoreCommandExecutor::new(store, (), AggregateConflictRetryPolicy::default(), LockLimits::default());
/// ```
#[must_use]
pub struct EventSourcedStore<R, A>
where
    R: EventRepository,
    A: Aggregate + Send + Sync,
{
    repository: R,
    snapshot_policy: SnapshotPolicy,
    event_upcasters: Arc<[Box<dyn EventUpcaster>]>,
    _phantom: PhantomData<A>,
}

// By hand: the repository need not be `Debug`, and the upcasters are trait objects.
impl<R, A> fmt::Debug for EventSourcedStore<R, A>
where
    R: EventRepository,
    A: Aggregate + Send + Sync,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSourcedStore")
            .field("aggregate_type", &A::TYPE)
            .field("snapshot_policy", &self.snapshot_policy)
            .field("upcasters", &self.event_upcasters.len())
            .finish_non_exhaustive()
    }
}

impl<R, A> Clone for EventSourcedStore<R, A>
where
    R: EventRepository + Clone,
    A: Aggregate + Send + Sync,
{
    fn clone(&self) -> Self {
        Self {
            repository: self.repository.clone(),
            snapshot_policy: self.snapshot_policy,
            event_upcasters: self.event_upcasters.clone(),
            _phantom: PhantomData,
        }
    }
}

impl<R, A> EventSourcedStore<R, A>
where
    R: EventRepository,
    A: Aggregate + Send + Sync,
{
    /// A store over `repo` without snapshots or upcasters: every load replays the aggregate's whole history.
    pub fn new(repo: R) -> Self {
        Self {
            repository: repo,
            snapshot_policy: SnapshotPolicy::Disabled,
            event_upcasters: Arc::new([]),
            _phantom: PhantomData,
        }
    }

    /// Keeps a snapshot of the aggregate every `snapshot_interval` events, which is never zero: a load reads the
    /// snapshot and the events after it instead of the whole history.
    pub fn with_snapshots(mut self, snapshot_interval: NonZeroUsize) -> Self {
        self.snapshot_policy = SnapshotPolicy::Every(snapshot_interval);
        self
    }

    /// Passes every event a load reads through `event_upcasters`, in the given order: each one gets the event as the
    /// ones before it left it, so the upcaster of an older version comes before that of a newer one.
    pub fn with_upcasters(mut self, event_upcasters: Vec<Box<dyn EventUpcaster>>) -> Self {
        self.event_upcasters = event_upcasters.into();
        self
    }
}

impl<R, A> AggregateStore<A> for EventSourcedStore<R, A>
where
    R: EventRepository,
    A: Aggregate + Send + Sync,
{
    type Context = CommittedAggregate<A>;

    async fn load_events(&self, aggregate_id: &str) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        let serialized_events = self.repository.events::<A>(aggregate_id).await?;
        deserialize_events(serialized_events, &self.event_upcasters)
    }

    async fn load_aggregate(&self, aggregate_id: &str) -> Result<CommittedAggregate<A>, PersistenceError> {
        let mut context: CommittedAggregate<A> = if self.snapshot_policy == SnapshotPolicy::Disabled {
            CommittedAggregate::empty(aggregate_id)
        } else {
            let snapshot = self.repository.snapshot::<A>(aggregate_id).await?;
            match snapshot {
                Some(snapshot) => {
                    let revision = snapshot.revision;
                    match snapshot.try_into() {
                        Err(PersistenceError::Deserialization(_)) => {
                            // A snapshot of an older shape of the aggregate does not decode: the load replays the
                            // whole history, and the next snapshot replaces this one under the following revision.
                            let mut context = CommittedAggregate::empty(aggregate_id);
                            context.snapshot_revision = Some(revision);
                            context
                        }
                        r => r?,
                    }
                }
                None => CommittedAggregate::empty(aggregate_id),
            }
        };
        let events_to_apply = match self.snapshot_policy {
            SnapshotPolicy::Disabled => self.repository.events::<A>(aggregate_id).await?,
            SnapshotPolicy::Every(_) => self.repository.events_after::<A>(aggregate_id, context.last_sequence).await?,
        };
        context.applied_commands.reserve_exact(events_to_apply.len());
        // Decoded and applied one by one, never collected: an event that does not decode fails the load, and the
        // state the events before it built is dropped with the context.
        for event in events_to_apply {
            let envelope: EventEnvelope<A> = event.decode(&self.event_upcasters)?;
            context.applied_commands.push((envelope.command_id, envelope.sequence));
            context.last_sequence = envelope.sequence;
            context.aggregate.apply(envelope.payload);
        }
        Ok(context)
    }

    async fn sequence_of_command(&self, aggregate_id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
        self.repository.sequence_of_command::<A>(aggregate_id, command_id).await
    }

    async fn commit(
        &self,
        events: Vec<A::Event>,
        context: CommittedAggregate<A>,
        stamp: EventStamp,
        tasks: &[NewTask],
    ) -> Result<Vec<EventEnvelope<A>>, PersistenceError> {
        let aggregate_id = context.aggregate_id.clone();
        let last_sequence = context.last_sequence;
        crate::journal::checked_counter_add(last_sequence, events.len())?;

        let snapshot_prefix_len = self.snapshot_policy.snapshot_prefix_len(context.last_sequence, events.len());
        let snapshot_update = if snapshot_prefix_len == 0 {
            None
        } else {
            let revision = crate::journal::checked_counter_add(context.snapshot_revision.unwrap_or(0), 1)?;
            Some(Self::snapshot_update_from_events(
                &events,
                context,
                snapshot_prefix_len,
                revision,
            )?)
        };
        let wrapped_events = Self::wrap_events(&aggregate_id, last_sequence, events, &stamp);
        let serialized_events: Vec<SerializedEvent> = serialize_events(&wrapped_events)?;
        self.repository
            .persist_with_tasks::<A>(&serialized_events, snapshot_update, tasks)
            .await?;
        Ok(wrapped_events)
    }
}

impl<R, A> EventSourcedStore<R, A>
where
    A: Aggregate + Send + Sync,
    R: EventRepository,
{
    fn snapshot_update_from_events(
        events: &[A::Event],
        mut context: CommittedAggregate<A>,
        prefix: usize,
        revision: usize,
    ) -> Result<SerializedSnapshot, PersistenceError> {
        for event in events.iter().take(prefix).cloned() {
            context.aggregate.apply(event);
        }
        Ok(SerializedSnapshot {
            aggregate_id: context.aggregate_id,
            payload: serde_json::to_string(&context.aggregate)?,
            last_sequence: context.last_sequence + prefix,
            revision,
        })
    }

    /// Wraps a set of events with their sequence numbers and `stamp`, as persistence and publishing need them.
    fn wrap_events(aggregate_id: &str, last_sequence: usize, events: Vec<A::Event>, stamp: &EventStamp) -> Vec<EventEnvelope<A>> {
        events
            .into_iter()
            .enumerate()
            .map(|(offset, payload)| EventEnvelope {
                aggregate_id: aggregate_id.to_string(),
                sequence: last_sequence + offset + 1,
                command_id: stamp.command_id,
                correlation_id: stamp.correlation_id,
                recorded_at: stamp.recorded_at,
                payload,
                metadata: stamp.metadata.clone(),
            })
            .collect()
    }
}

/// Last committed aggregate state and optimistic metadata for `EventSourcedStore`.
pub struct CommittedAggregate<A: Aggregate> {
    /// The id of the loaded aggregate.
    pub aggregate_id: String,
    /// Its state: the snapshot, if any, with the events after it applied.
    pub aggregate: A,
    /// The sequence of its last committed event, 0 when it has none; a commit continues after it.
    pub last_sequence: usize,
    /// The revision of its stored snapshot, `None` when it has none; the next snapshot takes the revision after it.
    pub snapshot_revision: Option<usize>,
    /// The command id and the sequence of every event the load applied (those after the snapshot), in order.
    applied_commands: Vec<(CommandId, usize)>,
}

// By hand: the aggregate need not be `Debug`.
impl<A: Aggregate> fmt::Debug for CommittedAggregate<A> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommittedAggregate")
            .field("aggregate_id", &self.aggregate_id)
            .field("last_sequence", &self.last_sequence)
            .field("snapshot_revision", &self.snapshot_revision)
            .finish_non_exhaustive()
    }
}

impl<A: Aggregate> CommittedAggregate<A> {
    pub(crate) fn empty(aggregate_id: &str) -> Self {
        Self {
            aggregate_id: aggregate_id.to_string(),
            aggregate: A::default(),
            last_sequence: 0,
            snapshot_revision: None,
            applied_commands: Vec::new(),
        }
    }
}

impl<A: Aggregate> AggregateContext<A> for CommittedAggregate<A> {
    fn aggregate(&self) -> &A {
        &self.aggregate
    }

    fn sequence_of_command(&self, command_id: CommandId) -> Option<usize> {
        self.applied_commands
            .iter()
            .find_map(|&(applied, sequence)| (applied == command_id).then_some(sequence))
    }
}

impl<A: Aggregate> TryFrom<SerializedSnapshot> for CommittedAggregate<A> {
    type Error = PersistenceError;

    fn try_from(snapshot: SerializedSnapshot) -> Result<Self, Self::Error> {
        let aggregate = decode_stored(&snapshot.payload)?;
        Ok(Self {
            aggregate_id: snapshot.aggregate_id,
            aggregate,
            last_sequence: snapshot.last_sequence,
            snapshot_revision: Some(snapshot.revision),
            applied_commands: Vec::new(),
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::{
        domain::{
            aggregate::Aggregate,
            command::{CommandId, Decide},
            event::Events,
        },
        journal::{
            PersistenceError,
            feed::{FeedEntry, Position},
            repository::EventRepository,
            serialized_event::SerializedEvent,
            snapshot::SerializedSnapshot,
        },
    };
    use chrono::{SubsecRound, Utc};
    use serde::{Deserialize, Serialize};
    use std::{collections::HashMap, convert::Infallible, num::NonZeroUsize, sync::Mutex};

    /// A snapshot interval of `events` events, which is positive in every test.
    pub(crate) fn every(events: usize) -> NonZeroUsize {
        NonZeroUsize::new(events).expect("a snapshot interval of a test is positive")
    }

    /// The aggregate of these tests, which the tests of other modules borrow when any aggregate will do: `Opened`
    /// leaves the count as it is, every `Incremented` adds one.
    #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
    pub(crate) struct Counter {
        pub(crate) count: usize,
    }

    #[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
    pub(crate) enum CounterEvent {
        Opened,
        Incremented,
    }

    /// The version every counter event is written with.
    pub(crate) const COUNTER_EVENT_VERSION: &str = "1";

    impl Events for CounterEvent {
        fn event_type(&self) -> &'static str {
            match self {
                Self::Opened => "opened",
                Self::Incremented => "incremented",
            }
        }
        fn event_version(&self) -> &'static str {
            COUNTER_EVENT_VERSION
        }
    }

    /// The one command of the counter, never refused.
    #[derive(Debug)]
    pub(crate) enum CounterCommand {
        Increment,
    }

    /// The counter needs no rules: a unit value stands for them.
    #[derive(Clone, Debug)]
    pub(crate) struct CounterRules;

    impl Aggregate for Counter {
        const TYPE: &'static str = "counter";
        type Id = String;
        type Command = CounterCommand;
        type Event = CounterEvent;
        type Rejection = Infallible;
        type Rules = CounterRules;

        fn apply(&mut self, event: CounterEvent) {
            if event == CounterEvent::Incremented {
                self.count += 1;
            }
        }
    }

    impl Decide<Counter> for CounterCommand {
        fn decide(self, _: &Counter, _: &CounterRules) -> Result<CounterEvent, Infallible> {
            match self {
                Self::Increment => Ok(CounterEvent::Incremented),
            }
        }
    }

    /// The one answer a test gives a read, taken by the first call.
    type Scripted<T> = Mutex<Option<Result<T, PersistenceError>>>;

    /// What a test does with the events and the snapshot a commit hands the repository.
    type WriteCheck = Box<dyn FnOnce(&[SerializedEvent], Option<SerializedSnapshot>) + Send>;

    /// A repository playing a script: each read returns once the answer the test gave it, the write goes to the test's
    /// check or fails as told. A call the script lacks fails the test, so a test also states which calls a store makes.
    #[derive(Default)]
    pub(crate) struct ScriptedRepository {
        history: Scripted<Vec<SerializedEvent>>,
        tail: Scripted<Vec<SerializedEvent>>,
        snapshot: Scripted<Option<SerializedSnapshot>>,
        write: Scripted<WriteCheck>,
    }

    impl ScriptedRepository {
        /// The answer to `events`: the whole history, which a store without snapshots loads.
        pub(crate) fn history(self, answer: Result<Vec<SerializedEvent>, PersistenceError>) -> Self {
            Self {
                history: Mutex::new(Some(answer)),
                ..self
            }
        }

        /// The answer to `events_after`: the events a store with snapshots loads after its snapshot.
        pub(crate) fn tail(self, answer: Result<Vec<SerializedEvent>, PersistenceError>) -> Self {
            Self {
                tail: Mutex::new(Some(answer)),
                ..self
            }
        }

        pub(crate) fn snapshot(self, answer: Result<Option<SerializedSnapshot>, PersistenceError>) -> Self {
            Self {
                snapshot: Mutex::new(Some(answer)),
                ..self
            }
        }

        /// The write succeeds after `check` has looked at it.
        pub(crate) fn on_write(
            self,
            check: impl FnOnce(&[SerializedEvent], Option<SerializedSnapshot>) + Send + 'static,
        ) -> Self {
            Self {
                write: Mutex::new(Some(Ok(Box::new(check)))),
                ..self
            }
        }

        pub(crate) fn failing_write(self, error: PersistenceError) -> Self {
            Self {
                write: Mutex::new(Some(Err(error))),
                ..self
            }
        }
    }

    fn play<T>(script: &Scripted<T>, call: &str) -> Result<T, PersistenceError> {
        script
            .lock()
            .unwrap()
            .take()
            .unwrap_or_else(|| panic!("the script has no answer to {call}"))
    }

    impl EventRepository for ScriptedRepository {
        async fn events<A: Aggregate>(&self, _: &str) -> Result<Vec<SerializedEvent>, PersistenceError> {
            play(&self.history, "events")
        }
        async fn events_after<A: Aggregate>(&self, _: &str, _: usize) -> Result<Vec<SerializedEvent>, PersistenceError> {
            play(&self.tail, "events_after")
        }
        async fn snapshot<A: Aggregate>(&self, _: &str) -> Result<Option<SerializedSnapshot>, PersistenceError> {
            play(&self.snapshot, "snapshot")
        }
        async fn sequence_of_command<A: Aggregate>(&self, _: &str, _: CommandId) -> Result<Option<usize>, PersistenceError> {
            Ok(None)
        }
        async fn persist<A: Aggregate>(
            &self,
            events: &[SerializedEvent],
            snapshot_update: Option<SerializedSnapshot>,
        ) -> Result<(), PersistenceError> {
            let check = play(&self.write, "persist")?;
            check(events, snapshot_update);
            Ok(())
        }
        async fn feed_after<A: Aggregate>(&self, _: Position, _: usize) -> Result<Vec<FeedEntry>, PersistenceError> {
            panic!("the aggregate store never reads the feed")
        }
        async fn head<A: Aggregate>(&self) -> Result<Position, PersistenceError> {
            panic!("the aggregate store never reads the head of the feed")
        }
        async fn aggregate_ids_after<A: Aggregate>(&self, _: &str, _: usize) -> Result<Vec<String>, PersistenceError> {
            panic!("the aggregate store never lists aggregates")
        }
    }

    pub(crate) const COUNTER_ID: &str = "counter-1";

    /// A stamp with fresh ids and the time of now, whole microseconds, carrying `metadata`.
    pub(crate) fn test_stamp(metadata: HashMap<String, String>) -> EventStamp {
        let command_id = CommandId::generate();
        EventStamp {
            command_id,
            correlation_id: command_id,
            recorded_at: Utc::now().trunc_subsecs(6),
            metadata,
        }
    }

    /// `event` as the repository keeps it at `sequence` of the counter `COUNTER_ID`.
    pub(crate) fn stored(sequence: usize, event: CounterEvent) -> SerializedEvent {
        SerializedEvent {
            aggregate_id: COUNTER_ID.to_owned(),
            sequence,
            aggregate_type: Counter::TYPE.to_owned(),
            event_type: event.event_type().to_owned(),
            event_version: event.event_version().to_owned(),
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            recorded_at: Utc::now().trunc_subsecs(6),
            payload: serde_json::to_string(&event).unwrap(),
            metadata: serde_json::json!({}).to_string(),
        }
    }

    /// The snapshot of the counter `COUNTER_ID` in `state` after its event `last_sequence`, written as `revision`.
    pub(crate) fn snapshot_of(state: &Counter, last_sequence: usize, revision: usize) -> SerializedSnapshot {
        SerializedSnapshot {
            aggregate_id: COUNTER_ID.to_owned(),
            payload: serde_json::to_string(&state).unwrap(),
            last_sequence,
            revision,
        }
    }

    /// A store over `repository`, with a snapshot every two events when `snapshots`.
    fn store(repository: ScriptedRepository, snapshots: bool) -> EventSourcedStore<ScriptedRepository, Counter> {
        let store = EventSourcedStore::new(repository);
        if snapshots { store.with_snapshots(every(2)) } else { store }
    }

    /// What a context knows of the commands: the events the load applied, and no others.
    mod command_ids_of_the_load {
        use super::*;
        use crate::journal::{AggregateContext, AggregateStore};

        fn event_of(command_id: CommandId, sequence: usize) -> SerializedEvent {
            SerializedEvent {
                command_id,
                ..stored(sequence, CounterEvent::Incremented)
            }
        }

        fn ids<const N: usize>() -> [CommandId; N] {
            std::array::from_fn(|_| CommandId::generate())
        }

        #[tokio::test]
        async fn a_load_without_snapshots_knows_the_command_of_every_event() {
            let [first, second, third, stranger] = ids();
            let repository =
                ScriptedRepository::default().history(Ok(vec![event_of(first, 1), event_of(second, 2), event_of(third, 3)]));
            let context = store(repository, false).load_aggregate(COUNTER_ID).await.unwrap();
            let known = [first, second, third, stranger].map(|command_id| context.sequence_of_command(command_id));
            assert_eq!(known, [Some(1), Some(2), Some(3), None]);
        }

        #[tokio::test]
        async fn a_load_with_a_snapshot_knows_only_the_events_after_it() {
            let [on_the_snapshot, fourth, fifth] = ids();
            // The repository reads the events after the snapshot; the one on it is not among them.
            let repository = ScriptedRepository::default()
                .snapshot(Ok(Some(snapshot_of(&Counter { count: 3 }, 3, 1))))
                .tail(Ok(vec![event_of(fourth, 4), event_of(fifth, 5)]));
            let context = store(repository, true).load_aggregate(COUNTER_ID).await.unwrap();
            let known = [on_the_snapshot, fourth, fifth].map(|command_id| context.sequence_of_command(command_id));
            assert_eq!(known, [None, Some(4), Some(5)]);
        }

        #[tokio::test]
        async fn an_empty_aggregate_knows_no_command() {
            for snapshots in [false, true] {
                let repository = if snapshots {
                    ScriptedRepository::default().snapshot(Ok(None)).tail(Ok(Vec::new()))
                } else {
                    ScriptedRepository::default().history(Ok(Vec::new()))
                };
                let context = store(repository, snapshots).load_aggregate(COUNTER_ID).await.unwrap();
                assert_eq!(
                    context.sequence_of_command(CommandId::generate()),
                    None,
                    "snapshots: {snapshots}"
                );
            }
        }

        #[tokio::test]
        async fn a_snapshot_that_does_not_parse_leaves_the_whole_history_to_the_load() {
            let [first, second] = ids();
            let unreadable = SerializedSnapshot {
                payload: serde_json::json!({ "total": "two" }).to_string(),
                ..snapshot_of(&Counter::default(), 2, 1)
            };
            let repository = ScriptedRepository::default()
                .snapshot(Ok(Some(unreadable)))
                .tail(Ok(vec![event_of(first, 1), event_of(second, 2)]));
            let context = store(repository, true).load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(
                [first, second].map(|command_id| context.sequence_of_command(command_id)),
                [Some(1), Some(2)]
            );
        }
    }

    /// Loading: the decoded events, and the aggregate built from its history or from its snapshot and the events after it.
    mod load {
        use super::*;
        use crate::journal::{AggregateStore, store::CommittedAggregate};

        fn is_the_read_failure<T>(result: Result<T, PersistenceError>) -> bool {
            matches!(result, Err(PersistenceError::Connection(error)) if error.to_string() == "read failed")
        }

        fn read_failure() -> PersistenceError {
            PersistenceError::Connection("read failed".into())
        }

        #[tokio::test]
        async fn the_events_come_decoded_in_the_order_of_the_repository() {
            // The events are always the whole history, whatever the snapshots.
            for snapshots in [false, true] {
                let repository = ScriptedRepository::default().history(Ok(vec![
                    stored(1, CounterEvent::Opened),
                    stored(2, CounterEvent::Incremented),
                ]));
                let events = store(repository, snapshots).load_events(COUNTER_ID).await.unwrap();
                let decoded: Vec<_> = events
                    .into_iter()
                    .map(|event| (event.aggregate_id, event.sequence, event.payload))
                    .collect();
                assert_eq!(
                    decoded,
                    [
                        (COUNTER_ID.to_owned(), 1, CounterEvent::Opened),
                        (COUNTER_ID.to_owned(), 2, CounterEvent::Incremented)
                    ],
                    "snapshots: {snapshots}"
                );
            }
        }

        #[tokio::test]
        async fn a_failed_read_reaches_the_caller_unchanged() {
            for snapshots in [false, true] {
                let repository = ScriptedRepository::default().history(Err(read_failure()));
                assert!(
                    is_the_read_failure(store(repository, snapshots).load_events(COUNTER_ID).await),
                    "the events, snapshots: {snapshots}"
                );
            }
            let repository = ScriptedRepository::default().history(Err(read_failure()));
            assert!(is_the_read_failure(store(repository, false).load_aggregate(COUNTER_ID).await));
            // With snapshots the snapshot is read first; its failure ends the load before the events.
            let repository = ScriptedRepository::default().snapshot(Err(read_failure()));
            assert!(is_the_read_failure(store(repository, true).load_aggregate(COUNTER_ID).await));
        }

        #[tokio::test]
        async fn an_aggregate_without_events_is_its_default_state() {
            for snapshots in [false, true] {
                let repository = if snapshots {
                    ScriptedRepository::default().snapshot(Ok(None)).tail(Ok(Vec::new()))
                } else {
                    ScriptedRepository::default().history(Ok(Vec::new()))
                };
                let context = store(repository, snapshots).load_aggregate(COUNTER_ID).await.unwrap();
                assert_eq!(
                    (
                        context.aggregate_id.as_str(),
                        context.last_sequence,
                        context.snapshot_revision
                    ),
                    (COUNTER_ID, 0, None),
                    "snapshots: {snapshots}"
                );
                assert_eq!(context.aggregate, Counter::default());
            }
        }

        #[test]
        fn a_store_and_a_context_print_what_identifies_them() {
            let context = CommittedAggregate::<Counter>::empty(COUNTER_ID);
            assert_eq!(
                format!("{context:?}"),
                r#"CommittedAggregate { aggregate_id: "counter-1", last_sequence: 0, snapshot_revision: None, .. }"#
            );
            let store = EventSourcedStore::<_, Counter>::new(ScriptedRepository::default()).with_snapshots(every(3));
            assert_eq!(
                format!("{store:?}"),
                r#"EventSourcedStore { aggregate_type: "counter", snapshot_policy: Every(3), upcasters: 0, .. }"#
            );
        }

        #[tokio::test]
        async fn without_snapshots_the_whole_history_builds_the_state() {
            let repository = ScriptedRepository::default().history(Ok(vec![
                stored(1, CounterEvent::Opened),
                stored(2, CounterEvent::Incremented),
                stored(3, CounterEvent::Incremented),
            ]));
            let context = store(repository, false).load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(context.aggregate, Counter { count: 2 });
            assert_eq!(
                (
                    context.aggregate_id.as_str(),
                    context.last_sequence,
                    context.snapshot_revision
                ),
                (COUNTER_ID, 3, None)
            );
        }

        #[tokio::test]
        async fn the_events_after_a_snapshot_continue_its_state() {
            let repository = ScriptedRepository::default()
                .snapshot(Ok(Some(snapshot_of(&Counter { count: 5 }, 6, 3))))
                .tail(Ok(vec![stored(7, CounterEvent::Incremented)]));
            let context = store(repository, true).load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(context.aggregate, Counter { count: 6 });
            assert_eq!(
                (
                    context.aggregate_id.as_str(),
                    context.last_sequence,
                    context.snapshot_revision
                ),
                (COUNTER_ID, 7, Some(3))
            );
        }

        #[tokio::test]
        async fn a_snapshot_of_an_older_shape_keeps_its_revision_and_the_history_rebuilds_the_state() {
            // The state no longer reads the snapshot: the load starts from the default state and reads the events from
            // the first, and the next snapshot replaces this one by its revision.
            let unreadable = SerializedSnapshot {
                payload: serde_json::json!({ "total": "two" }).to_string(),
                ..snapshot_of(&Counter::default(), 2, 4)
            };
            let repository = ScriptedRepository::default().snapshot(Ok(Some(unreadable))).tail(Ok(vec![
                stored(1, CounterEvent::Incremented),
                stored(2, CounterEvent::Incremented),
            ]));
            let context = store(repository, true).load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(context.aggregate, Counter { count: 2 });
            assert_eq!((context.last_sequence, context.snapshot_revision), (2, Some(4)));
        }
    }

    /// Committing: each new event follows the last sequence, and a commit that reaches a multiple of the interval writes
    /// the snapshot of the state at the last such sequence.
    mod commit {
        use super::CounterEvent::{Incremented, Opened};
        use super::*;
        use crate::journal::{AggregateStore, store::CommittedAggregate};

        struct Case {
            name: &'static str,
            /// A snapshot every two events, or none.
            snapshots: bool,
            last_sequence: usize,
            revision: Option<usize>,
            events: Vec<CounterEvent>,
            snapshot: Option<SerializedSnapshot>,
        }

        #[tokio::test]
        async fn the_events_follow_the_last_sequence_and_the_snapshot_lands_on_the_last_multiple_of_the_interval() {
            let cases = [
                Case {
                    name: "no snapshots: the events alone",
                    snapshots: false,
                    last_sequence: 0,
                    revision: None,
                    events: vec![Opened, Incremented, Incremented],
                    snapshot: None,
                },
                Case {
                    name: "the first event stops short of sequence 2",
                    snapshots: true,
                    last_sequence: 0,
                    revision: Some(0),
                    events: vec![Opened],
                    snapshot: None,
                },
                Case {
                    name: "sequence 3 stops short of sequence 4",
                    snapshots: true,
                    last_sequence: 2,
                    revision: Some(1),
                    events: vec![Incremented],
                    snapshot: None,
                },
                Case {
                    name: "sequence 2 reached by the second of three events",
                    snapshots: true,
                    last_sequence: 0,
                    revision: Some(0),
                    events: vec![Opened, Incremented, Incremented],
                    snapshot: Some(snapshot_of(&Counter { count: 1 }, 2, 1)),
                },
                Case {
                    name: "sequence 2 reached by the first event, the second waits for sequence 4",
                    snapshots: true,
                    last_sequence: 1,
                    revision: Some(1),
                    events: vec![Incremented, Incremented],
                    snapshot: Some(snapshot_of(&Counter { count: 1 }, 2, 2)),
                },
                Case {
                    name: "sequences 2 and 4 both reached: one snapshot, at 4",
                    snapshots: true,
                    last_sequence: 0,
                    revision: Some(0),
                    events: vec![Opened, Incremented, Incremented, Incremented, Incremented],
                    snapshot: Some(snapshot_of(&Counter { count: 3 }, 4, 1)),
                },
            ];
            for case in cases {
                let name = case.name;
                let sequences: Vec<usize> = (case.last_sequence + 1..=case.last_sequence + case.events.len()).collect();
                let persisted: Vec<(String, usize)> =
                    sequences.iter().map(|&sequence| (COUNTER_ID.to_owned(), sequence)).collect();
                let expected_snapshot = case.snapshot;
                let repository = ScriptedRepository::default().on_write(move |events, snapshot| {
                    let written: Vec<(String, usize)> = events
                        .iter()
                        .map(|event| (event.aggregate_id.clone(), event.sequence))
                        .collect();
                    assert_eq!(written, persisted, "{name}: the events written");
                    assert_eq!(snapshot, expected_snapshot, "{name}: the snapshot written");
                });
                let context = CommittedAggregate {
                    last_sequence: case.last_sequence,
                    snapshot_revision: case.revision,
                    ..CommittedAggregate::empty(COUNTER_ID)
                };
                let committed = store(repository, case.snapshots)
                    .commit(case.events.clone(), context, test_stamp(HashMap::new()), &[])
                    .await
                    .unwrap();
                let returned: Vec<(String, usize, CounterEvent)> = committed
                    .into_iter()
                    .map(|envelope| (envelope.aggregate_id, envelope.sequence, envelope.payload))
                    .collect();
                let expected: Vec<(String, usize, CounterEvent)> = sequences
                    .into_iter()
                    .zip(case.events)
                    .map(|(sequence, event)| (COUNTER_ID.to_owned(), sequence, event))
                    .collect();
                assert_eq!(returned, expected, "{name}: the envelopes returned");
            }
        }
    }

    #[tokio::test]
    async fn a_repository_without_an_outbox_refuses_tasks_before_writing_anything() {
        // No write in the script: reaching the repository's write fails the test.
        let store = EventSourcedStore::<_, Counter>::new(ScriptedRepository::default());
        let task = crate::task::NewTask::from_payload(
            crate::task::format::TaskFormat::try_new("notify", 1).unwrap(),
            serde_json::json!({}),
        )
        .unwrap();
        let context = super::CommittedAggregate::empty(COUNTER_ID);
        let result = crate::journal::AggregateStore::commit(
            &store,
            vec![CounterEvent::Opened],
            context,
            test_stamp(HashMap::new()),
            &[task],
        )
        .await;
        let Err(PersistenceError::Unexpected(error)) = result else {
            panic!("a repository without an outbox refuses tasks");
        };
        assert_eq!(
            error.to_string(),
            "the event repository has no outbox: its commits cannot publish tasks"
        );
    }
}

#[cfg(test)]
mod contract_tests {
    use super::tests::*;
    use super::*;
    use crate::journal::serialized_event::tests::property_config;
    use proptest::prelude::*;
    use std::collections::HashMap;

    #[test]
    fn a_snapshot_covers_the_new_events_up_to_the_last_multiple_of_the_interval() {
        assert_eq!(SnapshotPolicy::Disabled.snapshot_prefix_len(3, 9), 0, "no snapshots");
        // (sequence before the commit, new events, interval) → the new events the snapshot covers
        for (sequence, count, interval, covered) in [
            (0, 2, 3, 0),  // sequences 1–2: no multiple of 3
            (0, 3, 3, 3),  // sequences 1–3: 3
            (1, 2, 3, 2),  // sequences 2–3: 3
            (2, 6, 3, 4),  // sequences 3–8: 3 and 6, the last is 6
            (2, 7, 3, 7),  // sequences 3–9: 3, 6 and 9
            (6, 2, 3, 0),  // sequences 7–8: none, 6 is already behind
            (10, 1, 1, 1), // every event is a multiple of 1
            (4, 0, 2, 0),  // nothing committed, nothing covered
        ] {
            assert_eq!(
                SnapshotPolicy::Every(every(interval)).snapshot_prefix_len(sequence, count),
                covered,
                "after {sequence}, {count} events, every {interval}"
            );
        }
    }

    proptest! {
        #![proptest_config(property_config())]
        #[test]
        fn property_snapshot_boundary_matches_enumerated_prefix(interval in 1usize..40, sequence in 0usize..100, count in 0usize..120) {
            let expected = (1..=count).filter(|offset| (sequence + offset).is_multiple_of(interval)).max().unwrap_or(0);
            prop_assert_eq!(SnapshotPolicy::Every(every(interval)).snapshot_prefix_len(sequence, count), expected);
            prop_assert_eq!(SnapshotPolicy::Disabled.snapshot_prefix_len(sequence, count), 0);
        }
    }
    #[tokio::test]
    async fn persist_and_tail_technical_failures_are_not_conflicts() {
        let store = EventSourcedStore::<_, Counter>::new(
            ScriptedRepository::default().failing_write(PersistenceError::Connection("persist failed".into())),
        );
        let context = CommittedAggregate::empty("a");
        assert!(
            matches!(store.commit(vec![CounterEvent::Opened], context, test_stamp(HashMap::new()), &[]).await, Err(PersistenceError::Connection(e)) if e.to_string() == "persist failed")
        );
        let store = EventSourcedStore::<_, Counter>::new(
            ScriptedRepository::default()
                .snapshot(Ok(None))
                .tail(Err(PersistenceError::Unexpected("tail failed".into()))),
        )
        .with_snapshots(every(2));
        assert!(
            matches!(store.load_aggregate("a").await, Err(PersistenceError::Unexpected(e)) if e.to_string() == "tail failed")
        );
        let mut bad = stored(1, CounterEvent::Opened);
        bad.payload = serde_json::json!({"unknown":true}).to_string();
        let store =
            EventSourcedStore::<_, Counter>::new(ScriptedRepository::default().snapshot(Ok(None)).tail(Ok(vec![bad.clone()])))
                .with_snapshots(every(2));
        assert!(matches!(
            store.load_aggregate("a").await,
            Err(PersistenceError::Deserialization(_))
        ));
        // A history that breaks in the middle: the events before the bad one are applied, then the load fails, with or
        // without snapshots; no state of the half-loaded aggregate reaches the caller.
        bad.sequence = 2;
        let history = vec![
            stored(1, CounterEvent::Incremented),
            bad,
            stored(3, CounterEvent::Incremented),
        ];
        let store =
            EventSourcedStore::<_, Counter>::new(ScriptedRepository::default().snapshot(Ok(None)).tail(Ok(history.clone())))
                .with_snapshots(every(2));
        assert!(matches!(
            store.load_aggregate("a").await,
            Err(PersistenceError::Deserialization(_))
        ));
        let store = EventSourcedStore::<_, Counter>::new(ScriptedRepository::default().history(Ok(history)));
        assert!(matches!(
            store.load_aggregate("a").await,
            Err(PersistenceError::Deserialization(_))
        ));
    }
    #[tokio::test]
    async fn committed_envelopes_preserve_every_field_and_nonzero_sequence() {
        let metadata = HashMap::from([("trace".into(), "🦀".into())]);
        let stamp = test_stamp(metadata.clone());
        let expected = stamp.clone();
        let store = EventSourcedStore::<_, Counter>::new(ScriptedRepository::default().on_write(move |events, snapshot| {
            assert!(snapshot.is_none());
            assert_eq!(events.len(), 2);
            for (i, event) in events.iter().enumerate() {
                assert_eq!(event.aggregate_id, "id");
                assert_eq!(event.sequence, 10 + i);
                assert_eq!(event.aggregate_type, Counter::TYPE);
                assert_eq!(event.event_version, COUNTER_EVENT_VERSION);
                assert_eq!(
                    (event.command_id, event.correlation_id, event.recorded_at),
                    (expected.command_id, expected.correlation_id, expected.recorded_at)
                );
                assert_eq!(event.metadata, serde_json::to_string(&expected.metadata).unwrap());
                assert_eq!(
                    event.payload,
                    serde_json::to_string(&[CounterEvent::Opened, CounterEvent::Incremented][i]).unwrap()
                );
            }
        }));
        let mut context = CommittedAggregate::empty("id");
        context.last_sequence = 9;
        let result = store
            .commit(
                vec![CounterEvent::Opened, CounterEvent::Incremented],
                context,
                stamp.clone(),
                &[],
            )
            .await
            .unwrap();
        assert_eq!(result.len(), 2);
        for (i, event) in result.iter().enumerate() {
            assert_eq!(event.aggregate_id, "id");
            assert_eq!(event.sequence, 10 + i);
            assert_eq!(
                (event.command_id, event.correlation_id, event.recorded_at),
                (stamp.command_id, stamp.correlation_id, stamp.recorded_at)
            );
            assert_eq!(event.metadata, metadata);
        }
    }
}

#[cfg(test)]
mod serialization_failure_tests {
    use super::tests::{ScriptedRepository, test_stamp};
    use super::*;
    use crate::domain::{command::Decide, event::Events};
    use serde::{Deserialize, Serialize, Serializer};
    use std::collections::HashMap;
    #[derive(Clone, Debug, PartialEq, Deserialize)]
    struct Event(bool);
    impl Serialize for Event {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if self.0 {
                Err(serde::ser::Error::custom("event cannot serialize"))
            } else {
                serializer.serialize_bool(false)
            }
        }
    }
    impl Events for Event {
        fn event_type(&self) -> &'static str {
            "event"
        }
        fn event_version(&self) -> &'static str {
            "1"
        }
    }
    #[derive(Clone, Debug, Default, Deserialize)]
    struct State(bool);
    impl Serialize for State {
        fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
            if self.0 {
                Err(serde::ser::Error::custom("snapshot cannot serialize"))
            } else {
                serializer.serialize_bool(false)
            }
        }
    }
    impl Aggregate for State {
        const TYPE: &'static str = "broken_serializer";
        type Id = String;
        type Command = ();
        type Event = Event;
        type Rejection = std::convert::Infallible;
        type Rules = ();
        fn apply(&mut self, _: Event) {}
    }
    impl Decide<State> for () {
        fn decide(self, _: &State, _: &()) -> Result<Event, std::convert::Infallible> {
            Ok(Event(false))
        }
    }
    #[tokio::test]
    async fn serialization_failure_precedes_any_repository_write() {
        for snapshot in [false, true] {
            let repo =
                ScriptedRepository::default().on_write(|_, _| panic!("serialization failure must prevent repository writes"));
            let store = if snapshot {
                EventSourcedStore::<_, State>::new(repo).with_snapshots(NonZeroUsize::MIN)
            } else {
                EventSourcedStore::<_, State>::new(repo)
            };
            let context = CommittedAggregate {
                aggregate_id: "a".into(),
                aggregate: State(snapshot),
                last_sequence: 0,
                snapshot_revision: None,
                ..CommittedAggregate::empty("a")
            };
            let error = store
                .commit(vec![Event(!snapshot)], context, test_stamp(HashMap::new()), &[])
                .await
                .unwrap_err();
            assert!(matches!(error, PersistenceError::Deserialization(_)));
        }
    }

    #[tokio::test]
    async fn sequence_and_snapshot_version_overflow_precede_apply_serialization_and_persist() {
        for (sequence, version, count) in [(usize::MAX, None, 1), (usize::MAX - 1, None, 2), (0, Some(usize::MAX), 1)] {
            let repo = ScriptedRepository::default().on_write(|_, _| panic!("invalid batch reached persist"));
            let store = EventSourcedStore::<_, Guarded>::new(repo).with_snapshots(NonZeroUsize::MIN);
            let context = CommittedAggregate {
                aggregate_id: "overflow".into(),
                aggregate: Guarded,
                last_sequence: sequence,
                snapshot_revision: version,
                ..CommittedAggregate::empty("overflow")
            };
            let error = store
                .commit(vec![GuardedEvent; count], context, test_stamp(HashMap::new()), &[])
                .await
                .unwrap_err();
            assert!(matches!(error, PersistenceError::Unexpected(_)));
        }
    }
    #[tokio::test]
    async fn last_representable_sequence_and_snapshot_version_are_committed() {
        use super::tests::{Counter, CounterEvent};
        for snapshot in [false, true] {
            let repo = ScriptedRepository::default().on_write(move |events, update| {
                assert_eq!(events[0].sequence, usize::MAX);
                if snapshot {
                    assert_eq!(update.unwrap().revision, usize::MAX);
                } else {
                    assert!(update.is_none());
                }
            });
            let store = if snapshot {
                EventSourcedStore::<_, Counter>::new(repo).with_snapshots(NonZeroUsize::MIN)
            } else {
                EventSourcedStore::new(repo)
            };
            let context = CommittedAggregate {
                aggregate_id: "max".into(),
                aggregate: Counter::default(),
                last_sequence: usize::MAX - 1,
                snapshot_revision: Some(usize::MAX - 1),
                ..CommittedAggregate::empty("max")
            };
            assert_eq!(
                store
                    .commit(vec![CounterEvent::Incremented], context, test_stamp(HashMap::new()), &[])
                    .await
                    .unwrap()[0]
                    .sequence,
                usize::MAX
            );
        }
    }
    #[derive(Clone, Debug, Default, Deserialize)]
    struct Guarded;
    impl Serialize for Guarded {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            panic!("invalid batch serialized state")
        }
    }
    #[derive(Clone, Debug, PartialEq, Deserialize)]
    struct GuardedEvent;
    impl Serialize for GuardedEvent {
        fn serialize<S: Serializer>(&self, _: S) -> Result<S::Ok, S::Error> {
            panic!("invalid batch serialized event")
        }
    }
    impl Events for GuardedEvent {
        fn event_type(&self) -> &'static str {
            "guarded"
        }
        fn event_version(&self) -> &'static str {
            "1"
        }
    }
    impl Aggregate for Guarded {
        const TYPE: &'static str = "guarded";
        type Id = String;
        type Command = ();
        type Event = GuardedEvent;
        type Rejection = std::convert::Infallible;
        type Rules = ();
        fn apply(&mut self, _: GuardedEvent) {
            panic!("invalid batch applied event")
        }
    }
    impl Decide<Guarded> for () {
        fn decide(self, _: &Guarded, _: &()) -> Result<GuardedEvent, std::convert::Infallible> {
            Ok(GuardedEvent)
        }
    }
}

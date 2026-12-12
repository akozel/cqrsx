use crate::{
    domain::{
        aggregate::Aggregate,
        command::CommandId,
        event::{EventEnvelope, EventFormat, Events},
    },
    journal::{
        AggregateContext, AggregateStore, EventStamp, PersistenceError, decode_stored,
        repository::EventRepository,
        serialized_event::{SerializedEvent, deserialize_events, serialize_events},
        snapshot::SerializedSnapshot,
    },
    task::NewTask,
};
use std::{
    fmt::{self, Write},
    marker::PhantomData,
    num::NonZeroUsize,
    sync::Arc,
};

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
/// starts. An event of an older version reads as the current one: that is the decoding of the event type. A clone
/// clones the repository.
///
/// A snapshot carries a format: the version of the aggregate's state and the stored formats of its events. The store
/// uses a snapshot only of its own format and otherwise replays the history, and the first commit after such a load
/// writes a snapshot at once.
///
/// ```
/// # mod example {
/// # use cqrsx_core::domain::{aggregate::Aggregate, command::Decide, event::Events};
/// # use serde::{Deserialize, Serialize};
/// # #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
/// # pub struct Counted;
/// # impl Events for Counted {
/// #     fn event_type(&self) -> &'static str { "counted" }
/// #     fn event_version(&self) -> i32 { 1 }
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
    /// The first half of the format of every snapshot the store writes, and the one a snapshot it uses must have.
    snapshot_versions: Arc<str>,
    _phantom: PhantomData<A>,
}

/// The first half of the format of a snapshot, the same for every snapshot a build writes: the version of the
/// aggregate's state and every stored format of its events above version 1, in the order of the names.
fn snapshot_versions<A: Aggregate>() -> String {
    let mut versions: Vec<&EventFormat<'static>> = A::Event::FORMATS.iter().filter(|format| format.event_version > 1).collect();
    versions.sort_unstable_by_key(|format| (format.event_type, format.event_version));
    let mut text = format!("v{}", A::STATE_VERSION);
    for format in versions {
        // Writing to a `String` does not fail.
        let _ = write!(text, ";{}.{}", format.event_type, format.event_version);
    }
    text
}

/// Whether `part` of the second half of a snapshot's format names the stored format.
fn is_part(part: &str, format: EventFormat<'_>) -> bool {
    part.strip_prefix(format.event_type)
        .and_then(|rest| rest.strip_prefix('.'))
        .is_some_and(|version| version.parse() == Ok(format.event_version))
}

/// Adds a stored format to the second half of a snapshot's format: the formats of the events the state folds, each
/// once, in the order they were met. Nothing is allocated for a format already there. `Err` is the name of an event
/// type the format cannot carry, because it holds one of its separators.
fn fold<'a>(folded: &mut String, format: EventFormat<'a>) -> Result<(), &'a str> {
    if folded.split(';').any(|part| is_part(part, format)) {
        return Ok(());
    }
    if format.event_type.contains([';', '|']) {
        return Err(format.event_type);
    }
    if !folded.is_empty() {
        folded.push(';');
    }
    // Writing to a `String` does not fail.
    let _ = write!(folded, "{}.{}", format.event_type, format.event_version);
    Ok(())
}

// By hand: the repository need not be `Debug`.
impl<R, A> fmt::Debug for EventSourcedStore<R, A>
where
    R: EventRepository,
    A: Aggregate + Send + Sync,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventSourcedStore")
            .field("aggregate_type", &A::TYPE)
            .field("snapshot_policy", &self.snapshot_policy)
            .field("snapshot_versions", &self.snapshot_versions)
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
            snapshot_versions: self.snapshot_versions.clone(),
            _phantom: PhantomData,
        }
    }
}

impl<R, A> EventSourcedStore<R, A>
where
    R: EventRepository,
    A: Aggregate + Send + Sync,
{
    /// A store over `repo` without snapshots: every load replays the aggregate's whole history.
    pub fn new(repo: R) -> Self {
        Self {
            repository: repo,
            snapshot_policy: SnapshotPolicy::Disabled,
            snapshot_versions: snapshot_versions::<A>().into(),
            _phantom: PhantomData,
        }
    }

    /// The formats a snapshot of the format `stored` folds, when this store uses such a snapshot: its first half is
    /// the store's own and the store reads every format of the second. `None` is a snapshot of other code. An
    /// `Events` that lists no formats cannot tell what it reads: its second half is not checked.
    fn folded_of<'a>(&self, stored: &'a str) -> Option<&'a str> {
        let (versions, folded) = stored.split_once('|')?;
        if versions != &*self.snapshot_versions {
            return None;
        }
        let formats = A::Event::FORMATS;
        let reads = |part: &str| formats.iter().any(|format| is_part(part, *format));
        (formats.is_empty() || folded.split(';').filter(|part| !part.is_empty()).all(reads)).then_some(folded)
    }

    /// Keeps a snapshot of the aggregate every `snapshot_interval` events, which is never zero: a load reads the
    /// snapshot and the events after it instead of the whole history. A snapshot of another format is not used: the
    /// load replays the history, and the first commit after it writes a snapshot at once.
    pub fn with_snapshots(mut self, snapshot_interval: NonZeroUsize) -> Self {
        self.snapshot_policy = SnapshotPolicy::Every(snapshot_interval);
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
        deserialize_events(serialized_events)
    }

    async fn load_aggregate(&self, aggregate_id: &str) -> Result<CommittedAggregate<A>, PersistenceError> {
        let mut context: CommittedAggregate<A> = if self.snapshot_policy == SnapshotPolicy::Disabled {
            CommittedAggregate::empty(aggregate_id)
        } else {
            let snapshot = self.repository.snapshot::<A>(aggregate_id).await?;
            match snapshot {
                Some(snapshot) => match self.folded_of(&snapshot.format) {
                    // Another version of the state or of an event, or a format this code does not read: the snapshot
                    // of other code is never decoded. The load replays the whole history, and the next snapshot
                    // replaces this one under the following revision.
                    None => CommittedAggregate::unused(aggregate_id, snapshot.revision),
                    Some(folded) => {
                        let (revision, folded) = (snapshot.revision, folded.to_owned());
                        match CommittedAggregate::try_from(snapshot) {
                            Ok(mut context) => {
                                context.folded = folded;
                                context
                            }
                            // A snapshot is a cache: one that does not decode into the type of the state is handled
                            // as the snapshot of other code.
                            Err(_) => CommittedAggregate::unused(aggregate_id, revision),
                        }
                    }
                },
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
        let snapshots = self.snapshot_policy != SnapshotPolicy::Disabled;
        for event in events_to_apply {
            if snapshots && let Err(name) = fold(&mut context.folded, event.format()) {
                context.unnamed.get_or_insert_with(|| name.to_owned());
            }
            let envelope: EventEnvelope<A> = event.decode()?;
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

        let snapshot_prefix_len = if context.snapshot_unused {
            // The load replayed the whole history: this commit writes the snapshot at once, and the next load does
            // not replay it again. The later snapshots follow the interval.
            events.len()
        } else {
            self.snapshot_policy.snapshot_prefix_len(context.last_sequence, events.len())
        };
        let snapshot_update = if snapshot_prefix_len == 0 {
            None
        } else {
            let revision = crate::journal::checked_counter_add(context.snapshot_revision.unwrap_or(0), 1)?;
            Some(Self::snapshot_update_from_events(
                &events,
                context,
                snapshot_prefix_len,
                revision,
                &self.snapshot_versions,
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
        versions: &str,
    ) -> Result<SerializedSnapshot, PersistenceError> {
        for event in events.iter().take(prefix).cloned() {
            let format = EventFormat {
                event_type: event.event_type(),
                event_version: event.event_version(),
            };
            if let Err(name) = fold(&mut context.folded, format) {
                context.unnamed.get_or_insert_with(|| name.to_owned());
            }
            context.aggregate.apply(event);
        }
        if let Some(name) = context.unnamed {
            let refusal = format!("the event type `{name}` holds `;` or `|` and cannot be named in the format of a snapshot");
            return Err(PersistenceError::Unexpected(refusal.into()));
        }
        Ok(SerializedSnapshot {
            aggregate_id: context.aggregate_id,
            payload: serde_json::to_string(&context.aggregate)?,
            last_sequence: context.last_sequence + prefix,
            revision,
            format: format!("{versions}|{}", context.folded),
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
    /// The stored formats of the events the state folds: the second half of the format of its next snapshot.
    folded: String,
    /// A snapshot is stored and the load did not use it: the commit writes the next one at once.
    snapshot_unused: bool,
    /// An event type the format of a snapshot cannot name: a commit with a snapshot is refused.
    unnamed: Option<String>,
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
            folded: String::new(),
            snapshot_unused: false,
            unnamed: None,
        }
    }

    /// The start of a load that does not use the stored snapshot of `revision`: the whole history is replayed, and
    /// the next snapshot replaces the stored one under the following revision.
    fn unused(aggregate_id: &str, revision: usize) -> Self {
        Self {
            snapshot_revision: Some(revision),
            snapshot_unused: true,
            ..Self::empty(aggregate_id)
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
            folded: String::new(),
            snapshot_unused: false,
            unnamed: None,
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
            repository::{EventRepository, StoredFormat},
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
    pub(crate) const COUNTER_EVENT_VERSION: i32 = 1;

    impl Events for CounterEvent {
        fn event_type(&self) -> &'static str {
            match self {
                Self::Opened => "opened",
                Self::Incremented => "incremented",
            }
        }
        fn event_version(&self) -> i32 {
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
        async fn stored_formats<A: Aggregate>(&self) -> Result<Vec<StoredFormat>, PersistenceError> {
            Ok(Vec::new())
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
            event_version: event.event_version(),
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
            format: "v1|incremented.1".to_owned(),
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
                r#"EventSourcedStore { aggregate_type: "counter", snapshot_policy: Every(3), snapshot_versions: "v1", .. }"#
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
            // The first commit after it writes the snapshot at once, though sequence 3 is no multiple of the interval.
            let repository = ScriptedRepository::default()
                .snapshot(Ok(Some(unreadable)))
                .tail(Ok(vec![
                    stored(1, CounterEvent::Incremented),
                    stored(2, CounterEvent::Incremented),
                ]))
                .on_write(|_, snapshot| assert_eq!(snapshot, Some(snapshot_of(&Counter { count: 3 }, 3, 5))));
            let store = store(repository, true);
            let context = store.load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(context.aggregate, Counter { count: 2 });
            assert_eq!((context.last_sequence, context.snapshot_revision), (2, Some(4)));
            store
                .commit(vec![CounterEvent::Incremented], context, test_stamp(HashMap::new()), &[])
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn a_snapshot_of_another_format_keeps_its_revision_and_is_never_decoded() {
            // Not JSON: the load would fail if it decoded the snapshot; the format is checked before.
            let of_other_code = SerializedSnapshot {
                payload: "not json".to_owned(),
                format: "v9|incremented.1".to_owned(),
                ..snapshot_of(&Counter::default(), 2, 4)
            };
            let repository = ScriptedRepository::default()
                .snapshot(Ok(Some(of_other_code)))
                .tail(Ok(vec![
                    stored(1, CounterEvent::Incremented),
                    stored(2, CounterEvent::Incremented),
                ]))
                .on_write(|_, snapshot| assert_eq!(snapshot, Some(snapshot_of(&Counter { count: 3 }, 3, 5))));
            let store = store(repository, true);
            let context = store.load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(context.aggregate, Counter { count: 2 });
            assert_eq!((context.last_sequence, context.snapshot_revision), (2, Some(4)));
            // The commit writes a snapshot under the next revision.
            store
                .commit(vec![CounterEvent::Incremented], context, test_stamp(HashMap::new()), &[])
                .await
                .unwrap();
        }
    }

    /// The format of a snapshot: its two halves, the rule of its use, and what a load and a commit do with it.
    mod snapshot_format {
        use super::*;
        use crate::{
            domain::event::EventFormat,
            journal::{
                AggregateStore,
                feed::{FeedEntry, Position},
                store::CommittedAggregate,
            },
            memory::event_repository::MemoryEventRepository,
        };
        use std::sync::Arc;

        const fn format(event_type: &'static str, event_version: i32) -> EventFormat<'static> {
            EventFormat {
                event_type,
                event_version,
            }
        }

        /// An event kind written by hand: stored as `$event_type` at `$version`, reading the formats `$formats`.
        macro_rules! events {
            ($name:ident, $event_type:literal, $version:literal, $formats:expr) => {
                #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
                struct $name;
                impl Events for $name {
                    const FORMATS: &'static [EventFormat<'static>] = $formats;
                    fn event_type(&self) -> &'static str {
                        $event_type
                    }
                    fn event_version(&self) -> i32 {
                        $version
                    }
                }
            };
        }

        /// An aggregate of the type `booking` whose state counts its events, at the version `$state_version`.
        macro_rules! aggregate {
            ($name:ident, $event:ident, $state_version:literal) => {
                #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
                struct $name {
                    count: usize,
                }
                impl Aggregate for $name {
                    const TYPE: &'static str = "booking";
                    const STATE_VERSION: i32 = $state_version;
                    type Id = String;
                    type Command = ();
                    type Event = $event;
                    type Rejection = Infallible;
                    type Rules = ();
                    fn apply(&mut self, _: $event) {
                        self.count += 1;
                    }
                }
                impl Decide<$name> for () {
                    fn decide(self, _: &$name, _: &()) -> Result<$event, Infallible> {
                        Ok($event)
                    }
                }
            };
        }

        events!(
            SeatBooked,
            "SeatBooked",
            3,
            &[
                format("TicketSold", 1),
                format("SeatBooked", 3),
                format("SeatBooked", 1),
                format("SeatBooked", 2)
            ]
        );
        events!(
            SeatBookedOrCancelled,
            "SeatBooked",
            3,
            &[
                format("TicketSold", 1),
                format("SeatBooked", 3),
                format("SeatBooked", 1),
                format("SeatBooked", 2),
                format("Cancelled", 1)
            ]
        );
        events!(
            PaidOrBooked,
            "SeatBooked",
            2,
            &[
                format("SeatBooked", 2),
                format("Paid", 3),
                format("Paid", 2),
                format("Paid", 1)
            ]
        );
        events!(Read, "read", 2, &[format("read", 1), format("read", 2)]);
        aggregate!(Booking, SeatBooked, 1);
        aggregate!(BookingOfStateTwo, SeatBooked, 2);
        aggregate!(BookingWithCancellation, SeatBookedOrCancelled, 1);
        aggregate!(Payments, PaidOrBooked, 1);
        aggregate!(Reading, Read, 1);

        /// A store over a repository that has no script: only its own rules are asked.
        fn bare<A: Aggregate + Send + Sync>() -> EventSourcedStore<ScriptedRepository, A> {
            EventSourcedStore::new(ScriptedRepository::default())
        }

        #[test]
        fn the_first_half_of_a_snapshot_format_names_the_version_of_the_state_and_the_event_versions_above_one() {
            // No version above 1, and no list at all.
            assert_eq!(snapshot_versions::<Counter>(), "v1");
            // Versions above 1 in the order of the names, whatever the order of the list; version 1 is not named.
            assert_eq!(snapshot_versions::<Booking>(), "v1;SeatBooked.2;SeatBooked.3");
            assert_eq!(snapshot_versions::<Payments>(), "v1;Paid.2;Paid.3;SeatBooked.2");
            // The version of the state leads it.
            assert_eq!(snapshot_versions::<BookingOfStateTwo>(), "v2;SeatBooked.2;SeatBooked.3");
            // A new event type of the first version does not change it.
            assert_eq!(snapshot_versions::<BookingWithCancellation>(), snapshot_versions::<Booking>());
            // The list of an `Events` written by hand reaches it.
            assert_eq!(snapshot_versions::<Reading>(), "v1;read.2");
        }

        #[test]
        fn the_second_half_names_each_folded_format_once_in_the_order_met() {
            let mut folded = String::new();
            for (event_type, version) in [
                ("TicketSold", 1),
                ("SeatBooked", 3),
                ("TicketSold", 1),
                ("SeatBooked", 3),
                ("SeatBooked", 2),
            ] {
                assert_eq!(fold(&mut folded, format(event_type, version)), Ok(()));
            }
            assert_eq!(folded, "TicketSold.1;SeatBooked.3;SeatBooked.2");
            // A name that holds a separator is refused and leaves the text as it was.
            for name in ["seat;booked", "seat|booked"] {
                assert_eq!(fold(&mut folded, format(name, 1)), Err(name));
            }
            assert_eq!(folded, "TicketSold.1;SeatBooked.3;SeatBooked.2");
        }

        #[test]
        fn a_store_uses_a_snapshot_whose_first_half_is_its_own_and_whose_formats_it_reads() {
            let store = bare::<Booking>();
            let first_half = "v1;SeatBooked.2;SeatBooked.3";
            fn uses<'a>(store: &EventSourcedStore<ScriptedRepository, Booking>, stored: &'a str) -> Option<&'a str> {
                store.folded_of(stored)
            }
            assert_eq!(
                uses(&store, &format!("{first_half}|TicketSold.1;SeatBooked.3")),
                Some("TicketSold.1;SeatBooked.3")
            );
            // Nothing folded yet.
            assert_eq!(uses(&store, &format!("{first_half}|")), Some(""));
            // Another first half: another version of the state or of an event.
            assert_eq!(uses(&store, "v1;SeatBooked.3|TicketSold.1"), None);
            assert_eq!(uses(&store, "v2;SeatBooked.2;SeatBooked.3|TicketSold.1"), None);
            // A format this build does not read.
            assert_eq!(uses(&store, &format!("{first_half}|TicketSold.1;Cancelled.1")), None);
            assert_eq!(uses(&store, &format!("{first_half}|TicketSold.1;SeatBooked.4")), None);
            // Names that only start as a format it reads.
            assert_eq!(uses(&store, &format!("{first_half}|SeatBooked.30")), None);
            assert_eq!(uses(&store, &format!("{first_half}|SeatBookedTwice.1")), None);
            // No second half at all.
            assert_eq!(uses(&store, first_half), None);
        }

        #[tokio::test]
        async fn a_raised_version_of_the_state_is_another_first_half() {
            #[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
            struct CounterByTen {
                count: usize,
            }
            impl Aggregate for CounterByTen {
                const TYPE: &'static str = "counter";
                const STATE_VERSION: i32 = 2;
                type Id = String;
                type Command = CounterCommand;
                type Event = CounterEvent;
                type Rejection = Infallible;
                type Rules = CounterRules;
                fn apply(&mut self, event: CounterEvent) {
                    if event == CounterEvent::Incremented {
                        self.count += 10;
                    }
                }
            }
            impl Decide<CounterByTen> for CounterCommand {
                fn decide(self, _: &CounterByTen, _: &CounterRules) -> Result<CounterEvent, Infallible> {
                    Ok(CounterEvent::Incremented)
                }
            }
            // The snapshot of version 1 stands at event 6; the store of version 2 does not use it and counts the two
            // events of the history by its own `apply`.
            let repository = ScriptedRepository::default()
                .snapshot(Ok(Some(snapshot_of(&Counter { count: 5 }, 6, 3))))
                .tail(Ok(vec![
                    stored(1, CounterEvent::Incremented),
                    stored(2, CounterEvent::Incremented),
                ]));
            let store = EventSourcedStore::<_, CounterByTen>::new(repository).with_snapshots(every(2));
            let context = store.load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(context.aggregate, CounterByTen { count: 20 });
            assert_eq!((context.last_sequence, context.snapshot_revision), (2, Some(3)));
        }

        #[tokio::test]
        async fn events_that_list_no_formats_check_the_first_half_alone() {
            // The counter lists no formats: a snapshot that folds formats it never heard of is used.
            let repository = ScriptedRepository::default()
                .snapshot(Ok(Some(SerializedSnapshot {
                    format: "v1|unheard.1;of.7".to_owned(),
                    ..snapshot_of(&Counter { count: 5 }, 6, 3)
                })))
                .tail(Ok(Vec::new()));
            let context = store(repository, true).load_aggregate(COUNTER_ID).await.unwrap();
            assert_eq!(context.aggregate, Counter { count: 5 });
            assert_eq!((context.last_sequence, context.snapshot_revision), (6, Some(3)));
        }

        events!(Unnameable, "seat;booked", 1, &[]);
        aggregate!(Unnamed, Unnameable, 1);

        fn unnameable(sequence: usize) -> SerializedEvent {
            SerializedEvent {
                aggregate_type: Unnamed::TYPE.to_owned(),
                event_type: "seat;booked".to_owned(),
                payload: "null".to_owned(),
                ..stored(sequence, CounterEvent::Opened)
            }
        }

        #[tokio::test]
        async fn an_event_type_the_format_cannot_name_refuses_the_commit_that_writes_a_snapshot() {
            let stamp = || test_stamp(HashMap::new());
            // A commit without a snapshot due goes through, the name notwithstanding.
            let repository = ScriptedRepository::default().on_write(|_, snapshot| assert_eq!(snapshot, None));
            let store = EventSourcedStore::<_, Unnamed>::new(repository).with_snapshots(every(2));
            store
                .commit(vec![Unnameable], CommittedAggregate::empty(COUNTER_ID), stamp(), &[])
                .await
                .unwrap();

            // A commit that writes one is refused, and the script holds no write: nothing reaches the repository.
            let message = "the event type `seat;booked` holds `;` or `|` and cannot be named in the format of a snapshot";
            let refusal = |error: PersistenceError| match error {
                PersistenceError::Unexpected(text) => text.to_string(),
                other => panic!("{other:?}"),
            };
            // The name is in the event the commit folds into the snapshot ...
            let context = CommittedAggregate {
                last_sequence: 1,
                ..CommittedAggregate::empty(COUNTER_ID)
            };
            let store = EventSourcedStore::<_, Unnamed>::new(ScriptedRepository::default()).with_snapshots(every(2));
            let error = store.commit(vec![Unnameable], context, stamp(), &[]).await.unwrap_err();
            assert_eq!(refusal(error), message);
            // ... or in an event the load folded, and the commit's own events are fine.
            let repository = ScriptedRepository::default().snapshot(Ok(None)).tail(Ok(vec![unnameable(1)]));
            let store = EventSourcedStore::<_, Unnamed>::new(repository).with_snapshots(every(2));
            let context = store.load_aggregate(COUNTER_ID).await.unwrap();
            let error = store.commit(vec![Unnameable], context, stamp(), &[]).await.unwrap_err();
            assert_eq!(refusal(error), message);
        }

        /// The journal in memory that records how many events every load read after its snapshot and every snapshot
        /// written: the last event, the revision and the format of each.
        #[derive(Clone, Default)]
        struct Counting {
            inner: MemoryEventRepository,
            loads: Arc<Mutex<Vec<usize>>>,
            snapshots: Arc<Mutex<Vec<(usize, usize, String)>>>,
        }

        impl Counting {
            fn loads(&self) -> Vec<usize> {
                self.loads.lock().unwrap().clone()
            }
            fn snapshots(&self) -> Vec<(usize, usize, String)> {
                self.snapshots.lock().unwrap().clone()
            }
        }

        impl EventRepository for Counting {
            async fn events<A: Aggregate>(&self, id: &str) -> Result<Vec<SerializedEvent>, PersistenceError> {
                self.inner.events::<A>(id).await
            }
            async fn events_after<A: Aggregate>(&self, id: &str, after: usize) -> Result<Vec<SerializedEvent>, PersistenceError> {
                let events = self.inner.events_after::<A>(id, after).await?;
                self.loads.lock().unwrap().push(events.len());
                Ok(events)
            }
            async fn snapshot<A: Aggregate>(&self, id: &str) -> Result<Option<SerializedSnapshot>, PersistenceError> {
                self.inner.snapshot::<A>(id).await
            }
            async fn sequence_of_command<A: Aggregate>(
                &self,
                id: &str,
                command: CommandId,
            ) -> Result<Option<usize>, PersistenceError> {
                self.inner.sequence_of_command::<A>(id, command).await
            }
            async fn persist<A: Aggregate>(
                &self,
                events: &[SerializedEvent],
                snapshot: Option<SerializedSnapshot>,
            ) -> Result<(), PersistenceError> {
                if let Some(snapshot) = &snapshot {
                    let written = (snapshot.last_sequence, snapshot.revision, snapshot.format.clone());
                    self.snapshots.lock().unwrap().push(written);
                }
                self.inner.persist::<A>(events, snapshot).await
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
            async fn stored_formats<A: Aggregate>(&self) -> Result<Vec<StoredFormat>, PersistenceError> {
                self.inner.stored_formats::<A>().await
            }
        }

        /// 21 events of the counter and, at event 20, a snapshot of other code; a snapshot every 10 events.
        async fn counter_with_a_snapshot_of_other_code() -> (Counting, EventSourcedStore<Counting, Counter>) {
            let journal = Counting::default();
            let events: Vec<SerializedEvent> = (1..=21).map(|sequence| stored(sequence, CounterEvent::Incremented)).collect();
            let of_other_code = SerializedSnapshot {
                format: "v9|incremented.1".to_owned(),
                ..snapshot_of(&Counter { count: 20 }, 20, 1)
            };
            journal.inner.persist::<Counter>(&events, Some(of_other_code)).await.unwrap();
            let store = EventSourcedStore::<_, Counter>::new(journal.clone()).with_snapshots(every(10));
            (journal, store)
        }

        /// Commands of one counter, each a load and a commit of one event.
        async fn commands(store: &EventSourcedStore<Counting, Counter>, count: usize) {
            for _ in 0..count {
                let context = store.load_aggregate(COUNTER_ID).await.unwrap();
                store
                    .commit(vec![CounterEvent::Incremented], context, test_stamp(HashMap::new()), &[])
                    .await
                    .unwrap();
            }
        }

        /// Without the rule the loads of twelve commands read 21, 22, ... 29, 0, 1, 2 events: nine whole histories.
        /// Now the first commit writes the snapshot, at event 22, and the next one follows the interval, at event 30.
        #[tokio::test]
        async fn after_a_snapshot_it_does_not_use_the_store_reads_the_history_once() {
            let (journal, store) = counter_with_a_snapshot_of_other_code().await;
            commands(&store, 12).await;
            assert_eq!(journal.loads(), [21, 0, 1, 2, 3, 4, 5, 6, 7, 0, 1, 2]);
            let written = journal.snapshots();
            let revisions: Vec<(usize, usize)> = written.iter().map(|(last, revision, _)| (*last, *revision)).collect();
            assert_eq!(revisions, [(22, 2), (30, 3)]);
            assert!(written.iter().all(|(_, _, format)| format == "v1|incremented.1"));
        }

        /// A load that no commit follows (a command the rules refuse, a command without events) writes no snapshot:
        /// the next load reads the history again.
        #[tokio::test]
        async fn a_load_without_a_commit_reads_the_history_again() {
            let (journal, store) = counter_with_a_snapshot_of_other_code().await;
            for _ in 0..3 {
                store.load_aggregate(COUNTER_ID).await.unwrap();
            }
            assert_eq!(journal.loads(), [21, 21, 21]);
            assert!(journal.snapshots().is_empty());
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
                    snapshot: Some(SerializedSnapshot {
                        format: "v1|opened.1;incremented.1".to_owned(),
                        ..snapshot_of(&Counter { count: 1 }, 2, 1)
                    }),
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
                    snapshot: Some(SerializedSnapshot {
                        format: "v1|opened.1;incremented.1".to_owned(),
                        ..snapshot_of(&Counter { count: 3 }, 4, 1)
                    }),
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
        fn event_version(&self) -> i32 {
            1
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
        fn event_version(&self) -> i32 {
            1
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

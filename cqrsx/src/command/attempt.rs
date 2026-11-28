//! One attempt of a command on one aggregate: load, look the command id up, decide, plan the tasks, commit.

// Derived from cqrs-es 0.5.0 (Apache-2.0), copyright upstream contributors.
// Modified for cqrsx; see doc/components.md#upstream-attribution and cqrsx/licenses/.
#[cfg(test)]
use crate::domain::command::CommandId;
use crate::{
    command::{
        AttemptError, CommitReport,
        causation::Causation,
        planner::{Planning, TaskPlanner},
    },
    domain::{aggregate::Aggregate, command::Decide},
    journal::{AggregateContext, AggregateStore, EventStamp},
};
use chrono::{SubsecRound, Utc};
use std::{collections::HashMap, fmt};

/// One attempt of a command, the part of an executor that touches the store.
///
/// Changes are made only after loading the entire aggregate, so that the full context is understood:
/// 1. Load the aggregate: its snapshot and the events after it, applied in order to a new `Aggregate`.
/// 1. Look the command's id up in the aggregate's journal: an event of this id means the command was applied before and
///    the attempt ends as a duplicate, with nothing decided, planned or written.
/// 1. Decide an inbound command on the loaded state: one event or an error (see [`Decide`]).
/// 1. Plan the follow-up tasks of the decision, when a [`TaskPlanner`] is set.
/// 1. Stamp the event: the command's ids from its [`Causation`], the time of this attempt and the application's
///    metadata.
/// 1. Persist the event with its tasks or, on an error, nothing.
///
/// An attempt returns what it committed and hands it to nobody: the executor
/// ([`StoreCommandExecutor`](crate::command::executor::StoreCommandExecutor)) owns one attempt for its life,
/// the projection processors read the events from the journal and the task runtime claims the tasks from the
/// outbox. This is where an error of the journal ([`PersistenceError`](crate::journal::PersistenceError))
/// becomes the error of a command ([`AttemptError`]).
#[must_use]
pub(crate) struct CommandAttempt<A, S>
where
    A: Aggregate,
    S: AggregateStore<A>,
{
    store: S,
    rules: A::Rules,
    planning: Option<Planning<A>>,
}

// By hand: the store and the rules need not be `Debug`.
impl<A, S> fmt::Debug for CommandAttempt<A, S>
where
    A: Aggregate,
    S: AggregateStore<A>,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CommandAttempt")
            .field("aggregate_type", &A::TYPE)
            .field("task_planner", &self.planning.is_some())
            .finish_non_exhaustive()
    }
}

impl<A, S> CommandAttempt<A, S>
where
    A: Aggregate,
    S: AggregateStore<A>,
{
    /// An attempt on `store` with the rules the commands decide with ([`Aggregate::Rules`]) and no planner.
    pub(crate) fn new(store: S, rules: A::Rules) -> Self {
        Self {
            store,
            rules,
            planning: None,
        }
    }

    /// Plans the follow-up tasks of every decision through `planner`, after `decide` and before the commit; the
    /// tasks commit atomically with the attempt's events. One planner per attempt: a second call replaces the first.
    pub(crate) fn with_task_planner(mut self, planner: impl TaskPlanner<A> + 'static) -> Self
    where
        A::Command: Clone,
    {
        self.planning = Some(Planning::new(planner));
        self
    }

    /// The store the commands run against.
    pub(crate) fn store(&self) -> &S {
        &self.store
    }

    /// Executes a command that starts a new chain, with no metadata, formatting the id's text once; a test shortcut of
    /// [`run`](Self::run).
    #[cfg(test)]
    pub(crate) async fn execute(&self, id: &A::Id, command: A::Command) -> Result<CommitReport<A>, AttemptError<A::Rejection>>
    where
        A: Clone,
    {
        let command_id = CommandId::generate();
        let causation = Causation {
            command_id,
            correlation_id: command_id,
            causation_id: command_id.into(),
        };
        self.execute_with_metadata(id, command, &causation, HashMap::new()).await
    }

    /// Executes with `causation` and `metadata`, formatting the id's text once; a test shortcut of
    /// [`run`](Self::run).
    #[cfg(test)]
    pub(crate) async fn execute_with_metadata(
        &self,
        id: &A::Id,
        command: A::Command,
        causation: &Causation,
        metadata: HashMap<String, String>,
    ) -> Result<CommitReport<A>, AttemptError<A::Rejection>>
    where
        A: Clone,
    {
        self.run(id, &id.to_string(), command, causation, metadata).await
    }

    /// One attempt of a command on `id`, whose text (its `Display`) is `key`: the executor formats it once per
    /// command, for the lock and every attempt.
    ///
    /// Right after the load the command's id is looked up in the aggregate's journal; an event of that id ends the
    /// attempt with [`AttemptError::Duplicate`] and the number of that event, before anything is decided.
    ///
    /// The command decides on the committed state ([`Decide::decide`]), synchronously: one event or a rejection
    /// ([`AttemptError::Rejected`]), with nothing written. With a planner, the decision is planned before the
    /// commit: the planner sees the committed state, a copy of it with the event applied (made for the planner only),
    /// the command, the event, the application's `metadata` and the `causation`; the attempt stamps the causation on
    /// every task and derives its id. A planner error refuses the command ([`AttemptError::TaskPlan`]) with nothing
    /// written. The event is stamped with the ids of `causation`, the time just before the commit (every attempt
    /// takes its own) and `metadata`. `Clone` of the aggregate must provide independent state.
    pub(crate) async fn run(
        &self,
        id: &A::Id,
        key: &str,
        command: A::Command,
        causation: &Causation,
        metadata: HashMap<String, String>,
    ) -> Result<CommitReport<A>, AttemptError<A::Rejection>>
    where
        A: Clone,
    {
        let aggregate_context = self.store.load_aggregate(key).await?;
        if let Some(sequence) = self.store.sequence_of_command(key, causation.command_id).await? {
            return Err(AttemptError::Duplicate { sequence });
        }
        // The planner's decision needs the command after `decide` consumed it: one owned clone, kept for the
        // planner, never a borrow across an await, so a command that is `Send` but not `Sync` keeps the future
        // `Send`.
        let (command, kept) = match &self.planning {
            Some(planning) => (planning.clone_command(&command), Some(command)),
            None => (command, None),
        };
        let event = command
            .decide(aggregate_context.aggregate(), &self.rules)
            .map_err(AttemptError::Rejected)?;
        let tasks = match (&self.planning, &kept) {
            (Some(planning), Some(command)) => {
                // The state the commit leaves, for the planner only: one copy of the state and of the event.
                let before = aggregate_context.aggregate();
                let mut after = before.clone();
                after.apply(event.clone());
                planning
                    .plan(id, key, before, &after, command, &event, &metadata, causation)
                    .map_err(AttemptError::TaskPlan)?
            }
            _ => Vec::new(),
        };
        let stamp = EventStamp {
            command_id: causation.command_id,
            correlation_id: causation.correlation_id,
            recorded_at: Utc::now().trunc_subsecs(6),
            metadata,
        };
        let events = self.store.commit(vec![event], aggregate_context, stamp, &tasks).await?;
        Ok(CommitReport { events, tasks })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        command::planner::{Decision, TaskPlanError},
        domain::event::Events,
        journal::PersistenceError,
        journal::store::EventSourcedStore,
        journal::store::tests::{TestAggregate, TestCommands, TestService},
        memory::event_repository::MemoryEventRepository,
        task::{NewTask, Task, format::TaskFormat},
    };
    use serde::{Deserialize, Serialize};
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };

    type Mem<A> = EventSourcedStore<MemoryEventRepository, A>;

    /// A journal in memory under the store, as the framework in memory has it.
    fn mem_store<A: Aggregate>() -> Mem<A> {
        EventSourcedStore::new(MemoryEventRepository::default())
    }

    #[tokio::test]
    async fn execute_commits_and_returns_the_events_in_commit_order() {
        let store = mem_store::<TestAggregate>();
        let framework = CommandAttempt::new(store.clone(), TestService);
        let metadata = HashMap::from([("trace".to_owned(), "t-1".to_owned())]);
        let causation = new_chain();
        let before = Utc::now().trunc_subsecs(6);
        let committed = framework
            .execute_with_metadata(&"id".into(), TestCommands::DoSomething, &causation, metadata.clone())
            .await
            .unwrap();
        let after = Utc::now();
        assert_eq!(
            committed
                .events
                .iter()
                .map(|e| (e.aggregate_id.as_str(), e.sequence, &e.metadata))
                .collect::<Vec<_>>(),
            [("id", 1, &metadata)]
        );
        let event = &committed.events[0];
        assert_eq!(
            (event.command_id, event.correlation_id),
            (causation.command_id, causation.correlation_id)
        );
        assert!(
            (before..=after).contains(&event.recorded_at),
            "the attempt writes the time of its commit"
        );
        assert_eq!(event.recorded_at.timestamp_subsec_nanos() % 1_000, 0, "whole microseconds");
        assert!(committed.tasks.is_empty(), "no planner, no tasks");
        let next = framework.execute(&"id".into(), TestCommands::DoSomething).await.unwrap();
        assert_eq!(next.events.iter().map(|e| e.sequence).collect::<Vec<_>>(), [2]);
        assert_eq!(store.load_events("id").await.unwrap().len(), 2);
    }

    fn new_chain() -> Causation {
        let command_id = CommandId::generate();
        Causation {
            command_id,
            correlation_id: command_id,
            causation_id: command_id.into(),
        }
    }

    /// A command that counts its clones: the decision keeps one per attempt when a planner needs it.
    #[derive(Debug)]
    struct Probe {
        value: u32,
        clones: Arc<AtomicUsize>,
    }

    impl Clone for Probe {
        fn clone(&self) -> Self {
            self.clones.fetch_add(1, Ordering::SeqCst);
            Self {
                value: self.value,
                clones: self.clones.clone(),
            }
        }
    }

    fn probe(value: u32) -> Probe {
        Probe {
            value,
            clones: Arc::default(),
        }
    }

    /// Adds the probe's value; 13 is rejected.
    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    struct Echo(u32);

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Echoed(u32);

    impl Events for Echoed {
        fn event_type(&self) -> &'static str {
            "echoed"
        }
        fn event_version(&self) -> &'static str {
            "1"
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("unlucky")]
    struct Unlucky;

    impl Aggregate for Echo {
        const TYPE: &'static str = "echo";
        type Id = String;
        type Command = Probe;
        type Event = Echoed;
        type Rejection = Unlucky;
        type Rules = ();

        fn apply(&mut self, event: Echoed) {
            self.0 += event.0;
        }
    }

    impl Decide<Echo> for Probe {
        fn decide(self, _: &Echo, _: &()) -> Result<Echoed, Unlucky> {
            match self.value {
                13 => Err(Unlucky),
                value => Ok(Echoed(value)),
            }
        }
    }

    #[derive(Serialize)]
    struct Shout {
        total: u32,
    }

    impl Task for Shout {
        const TYPE: &'static str = "shout";
        const VERSION: i32 = 1;
    }

    type Seen = (u32, u32, u32, Echoed, HashMap<String, String>, Causation);

    /// Records what it saw and plans one shout of the new total; refuses when told to.
    #[derive(Clone, Default)]
    struct Recorder {
        seen: Arc<Mutex<Vec<Seen>>>,
        refuse: bool,
    }

    impl TaskPlanner<Echo> for Recorder {
        fn plan(&self, d: &Decision<'_, Echo>) -> Result<Vec<NewTask>, TaskPlanError> {
            self.seen.lock().unwrap().push((
                d.before.0,
                d.state.0,
                d.command.value,
                d.event.clone(),
                d.metadata.clone(),
                d.causation.clone(),
            ));
            if self.refuse {
                return Err(TaskPlanError::application("refused"));
            }
            Ok(vec![NewTask::try_new(Shout { total: d.state.0 })?])
        }
    }

    #[tokio::test]
    async fn the_planner_sees_the_decision_and_its_tasks_commit_with_the_events() {
        let recorder = Recorder::default();
        let framework = CommandAttempt::new(mem_store::<Echo>(), ()).with_task_planner(recorder.clone());
        framework.execute(&"e-1".into(), probe(5)).await.unwrap();
        let causation = Causation {
            command_id: CommandId::generate(),
            correlation_id: CommandId::generate(),
            causation_id: uuid::Uuid::now_v7(),
        };
        let metadata = HashMap::from([("trace".to_owned(), "t-1".to_owned())]);
        let report = framework
            .execute_with_metadata(&"e-1".into(), probe(7), &causation, metadata.clone())
            .await
            .unwrap();
        let seen = recorder.seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2);
        let (before, state, command, event, first_metadata, first_causation) = &seen[0];
        assert_eq!((*before, *state, *command, event), (0, 5, 5, &Echoed(5)));
        assert!(first_metadata.is_empty());
        assert_eq!(first_causation.command_id, first_causation.correlation_id);
        assert_eq!(first_causation.causation_id, uuid::Uuid::from(first_causation.command_id));
        assert_eq!(
            seen[1],
            (5, 12, 7, Echoed(7), metadata, causation.clone()),
            "before is the committed state, state has the event applied"
        );
        assert_eq!(report.events.iter().map(|e| e.sequence).collect::<Vec<_>>(), [2]);
        assert_eq!(report.tasks.len(), 1);
        let task = &report.tasks[0];
        assert_eq!(task.payload()["total"], 12);
        assert_eq!(task.id(), causation.task_id("echo", "e-1", &TaskFormat::of::<Shout>(), 0));
        assert_eq!(task.metadata()["correlation_id"], causation.correlation_id.to_string());
        assert_eq!(task.metadata()["causation_id"], causation.causation_id.to_string());
    }

    #[tokio::test]
    async fn a_rejection_plans_nothing() {
        let recorder = Recorder::default();
        let framework = CommandAttempt::new(mem_store::<Echo>(), ()).with_task_planner(recorder.clone());
        assert!(matches!(
            framework.execute(&"e-1".into(), probe(13)).await,
            Err(AttemptError::Rejected(Unlucky))
        ));
        assert!(recorder.seen.lock().unwrap().is_empty(), "the planner was never called");
    }

    /// The events applied, in order: the state shows how often each was applied.
    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    struct Tape(Vec<u32>);

    /// Every state a decision was taken on, written by the decision through its rules.
    type Decided = Arc<Mutex<Vec<Vec<u32>>>>;

    impl Aggregate for Tape {
        const TYPE: &'static str = "tape";
        type Id = String;
        type Command = u32;
        type Event = Echoed;
        type Rejection = Unlucky;
        type Rules = Decided;

        fn apply(&mut self, event: Echoed) {
            self.0.push(event.0);
        }
    }

    impl Decide<Tape> for u32 {
        fn decide(self, tape: &Tape, decided: &Decided) -> Result<Echoed, Unlucky> {
            decided.lock().unwrap().push(tape.0.clone());
            if self == 13 { Err(Unlucky) } else { Ok(Echoed(self)) }
        }
    }

    /// A state before and after a decision.
    type BeforeAndAfter = (Vec<u32>, Vec<u32>);

    /// The states before and after every decision the planner saw.
    #[derive(Clone, Default)]
    struct Before(Arc<Mutex<Vec<BeforeAndAfter>>>);

    impl TaskPlanner<Tape> for Before {
        fn plan(&self, d: &Decision<'_, Tape>) -> Result<Vec<NewTask>, TaskPlanError> {
            self.0.lock().unwrap().push((d.before.0.clone(), d.state.0.clone()));
            Ok(Vec::new())
        }
    }

    #[tokio::test]
    async fn decide_reads_the_committed_state_and_the_planner_sees_its_event_applied_once() {
        let (store, decided, planner) = (mem_store::<Tape>(), Decided::default(), Before::default());
        let framework = CommandAttempt::new(store.clone(), decided.clone()).with_task_planner(planner.clone());
        framework.execute(&"t-1".into(), 1).await.unwrap();
        framework.execute(&"t-1".into(), 2).await.unwrap();
        assert!(matches!(
            framework.execute(&"t-1".into(), 13).await,
            Err(AttemptError::Rejected(Unlucky))
        ));
        assert_eq!(
            *decided.lock().unwrap(),
            [vec![], vec![1], vec![1, 2]],
            "every command decided on the committed state"
        );
        assert_eq!(
            *planner.0.lock().unwrap(),
            [(vec![], vec![1]), (vec![1], vec![1, 2])],
            "the planner's copy has the event applied once; a rejection is not planned"
        );
        assert_eq!(
            store.load_events("t-1").await.unwrap().len(),
            2,
            "the rejection wrote nothing"
        );
    }

    #[tokio::test]
    async fn a_planning_error_refuses_the_command_and_commits_nothing() {
        let store = mem_store::<Echo>();
        let framework = CommandAttempt::new(store.clone(), ()).with_task_planner(Recorder {
            refuse: true,
            ..Recorder::default()
        });
        let Err(AttemptError::TaskPlan(error)) = framework.execute(&"e-1".into(), probe(5)).await else {
            panic!("a planning error refuses the command");
        };
        assert_eq!(error.to_string(), "refused");
        assert_eq!(AttemptError::<Unlucky>::TaskPlan(error).to_string(), "refused");
        assert!(store.load_events("e-1").await.unwrap().is_empty(), "nothing was committed");
    }

    #[tokio::test]
    async fn without_a_planner_the_command_is_moved_and_with_one_it_is_cloned_once() {
        let command = probe(5);
        let clones = command.clones.clone();
        CommandAttempt::new(mem_store::<Echo>(), ())
            .execute(&"e-1".into(), command)
            .await
            .unwrap();
        assert_eq!(clones.load(Ordering::SeqCst), 0);
        let command = probe(5);
        let clones = command.clones.clone();
        CommandAttempt::new(mem_store::<Echo>(), ())
            .with_task_planner(Recorder::default())
            .execute(&"e-1".into(), command)
            .await
            .unwrap();
        assert_eq!(clones.load(Ordering::SeqCst), 1, "one clone kept for the decision");
    }

    #[derive(Serialize)]
    struct Whisper {}

    impl Task for Whisper {
        const TYPE: &'static str = "whisper";
        const VERSION: i32 = 1;
    }

    struct Whisperer;

    impl TaskPlanner<Echo> for Whisperer {
        fn plan(&self, _: &Decision<'_, Echo>) -> Result<Vec<NewTask>, TaskPlanError> {
            Ok(vec![NewTask::try_new(Whisper {})?])
        }
    }

    #[tokio::test]
    async fn a_second_planner_replaces_the_first() {
        let recorder = Recorder::default();
        let framework = CommandAttempt::new(mem_store::<Echo>(), ())
            .with_task_planner(recorder.clone())
            .with_task_planner(Whisperer);
        let report = framework.execute(&"e-1".into(), probe(5)).await.unwrap();
        assert_eq!(report.tasks[0].format().to_string(), "whisper v1");
        assert!(recorder.seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_commit_report_compares_its_parts_and_shows_them() {
        let report = CommandAttempt::new(mem_store::<Echo>(), ())
            .with_task_planner(Recorder::default())
            .execute(&"e-1".into(), probe(5))
            .await
            .unwrap();
        assert_eq!(report.clone(), report);
        assert_ne!(report, CommitReport::default());
        let shown = format!("{report:?}");
        for part in ["CommitReport", "EventEnvelope", "Echoed(5)", "shout"] {
            assert!(shown.contains(part), "{shown}");
        }
        let mut other = report.clone();
        other.events[0].sequence += 1;
        assert_ne!(other, report, "envelopes compare by every field");
    }

    /// Where a [`FailingStore`] fails.
    #[derive(Clone, Copy, Debug)]
    enum FailAt {
        Load,
        Lookup,
        Commit,
    }

    /// A store whose calls fail with the journal error `fail()` returns, at the place `at` names.
    #[derive(Clone)]
    struct FailingStore {
        inner: Mem<Echo>,
        fail: fn() -> PersistenceError,
        at: FailAt,
    }

    impl AggregateStore<Echo> for FailingStore {
        type Context = <Mem<Echo> as AggregateStore<Echo>>::Context;

        async fn load_events(&self, id: &str) -> Result<Vec<crate::domain::event::EventEnvelope<Echo>>, PersistenceError> {
            self.inner.load_events(id).await
        }

        async fn load_aggregate(&self, id: &str) -> Result<Self::Context, PersistenceError> {
            match self.at {
                FailAt::Load => Err((self.fail)()),
                FailAt::Lookup | FailAt::Commit => self.inner.load_aggregate(id).await,
            }
        }

        async fn sequence_of_command(&self, id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
            match self.at {
                FailAt::Lookup => Err((self.fail)()),
                FailAt::Load | FailAt::Commit => self.inner.sequence_of_command(id, command_id).await,
            }
        }

        async fn commit(
            &self,
            events: Vec<Echoed>,
            context: Self::Context,
            stamp: EventStamp,
            tasks: &[NewTask],
        ) -> Result<Vec<crate::domain::event::EventEnvelope<Echo>>, PersistenceError> {
            match self.at {
                FailAt::Commit => Err((self.fail)()),
                FailAt::Load | FailAt::Lookup => self.inner.commit(events, context, stamp, tasks).await,
            }
        }
    }

    /// The attempt is where the journal's error becomes the command's: each category of the port, from the load, from
    /// the lookup of the command id and from the commit, arrives as the `AttemptError` its `From` names, with the cause
    /// kept.
    #[tokio::test]
    async fn a_journal_failure_of_a_load_a_lookup_or_a_commit_becomes_the_matching_command_error() {
        type Case = (fn() -> PersistenceError, &'static str);
        let cases: [Case; 5] = [
            (|| PersistenceError::Conflict, "conflict"),
            (|| PersistenceError::Connection("down".into()), "connection"),
            (|| PersistenceError::Deserialization("json".into()), "deserialization"),
            (|| PersistenceError::Unexpected("odd".into()), "unexpected"),
            (|| PersistenceError::SequenceGap { expected: 2, found: 5 }, "unexpected"),
        ];
        for at in [FailAt::Load, FailAt::Lookup, FailAt::Commit] {
            for (fail, expected) in cases {
                let inner = mem_store();
                let store = FailingStore {
                    inner: inner.clone(),
                    fail,
                    at,
                };
                let attempt = CommandAttempt::new(store, ());
                let error = attempt.execute(&"e-1".into(), probe(5)).await.unwrap_err();
                let category = match &error {
                    AttemptError::Conflict => "conflict",
                    AttemptError::Connection(_) => "connection",
                    AttemptError::Deserialization(_) => "deserialization",
                    AttemptError::Unexpected(_) => "unexpected",
                    AttemptError::Rejected(_) | AttemptError::Duplicate { .. } | AttemptError::TaskPlan(_) => "other",
                };
                assert_eq!(category, expected, "at: {at:?}");
                if expected != "conflict" {
                    assert_eq!(error.to_string(), fail().to_string(), "the cause is kept");
                }
                if matches!(at, FailAt::Lookup) {
                    assert!(
                        inner.load_events("e-1").await.unwrap().is_empty(),
                        "a failed lookup wrote nothing"
                    );
                }
            }
        }
    }

    fn chain_of(command_id: CommandId) -> Causation {
        Causation {
            command_id,
            correlation_id: command_id,
            causation_id: command_id.into(),
        }
    }

    #[tokio::test]
    async fn a_command_whose_id_is_in_the_journal_is_a_duplicate_and_decides_plans_and_commits_nothing() {
        let (store, decided, planner) = (mem_store::<Tape>(), Decided::default(), Before::default());
        let attempt = CommandAttempt::new(store.clone(), decided.clone()).with_task_planner(planner.clone());
        let (first, second) = (CommandId::generate(), CommandId::generate());
        attempt
            .execute_with_metadata(&"t-1".into(), 1, &chain_of(first), HashMap::new())
            .await
            .unwrap();
        attempt
            .execute_with_metadata(&"t-1".into(), 2, &chain_of(second), HashMap::new())
            .await
            .unwrap();
        // The same id with another value: the id decides, not the content; the number is its own event's, not the last.
        let again = attempt
            .execute_with_metadata(&"t-1".into(), 5, &chain_of(first), HashMap::new())
            .await;
        assert!(matches!(again, Err(AttemptError::Duplicate { sequence: 1 })), "{again:?}");
        let again = attempt
            .execute_with_metadata(&"t-1".into(), 5, &chain_of(second), HashMap::new())
            .await;
        assert!(matches!(again, Err(AttemptError::Duplicate { sequence: 2 })), "{again:?}");
        assert_eq!(decided.lock().unwrap().len(), 2, "a duplicate is not decided");
        assert_eq!(planner.0.lock().unwrap().len(), 2, "a duplicate is not planned");
        assert_eq!(store.load_events("t-1").await.unwrap().len(), 2, "a duplicate is not written");
    }

    #[tokio::test]
    async fn the_repeat_of_the_only_command_of_an_aggregate_is_a_duplicate_of_its_first_event() {
        let attempt = CommandAttempt::new(mem_store::<Tape>(), Decided::default());
        let only = CommandId::generate();
        attempt
            .execute_with_metadata(&"t-1".into(), 1, &chain_of(only), HashMap::new())
            .await
            .unwrap();
        let again = attempt
            .execute_with_metadata(&"t-1".into(), 1, &chain_of(only), HashMap::new())
            .await;
        assert!(matches!(again, Err(AttemptError::Duplicate { sequence: 1 })), "{again:?}");
    }
}

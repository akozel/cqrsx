//! One attempt of a command on one aggregate: load, compare the command id with the loaded events, decide, plan the
//! tasks, commit; an attempt that wrote nothing looks the id up in the journal.

// Derived from cqrs-es 0.5.0 (Apache-2.0), copyright upstream contributors.
// Modified for cqrsx; see doc/components.md#upstream-attribution and cqrsx/licenses/.
use crate::{
    command::{
        AttemptError, CommitReport,
        causation::Causation,
        planner::{Planning, TaskPlanner},
    },
    domain::{
        aggregate::Aggregate,
        command::{CommandId, Decide},
    },
    journal::{AggregateContext, AggregateStore, EventStamp, PersistenceError},
};
use chrono::{SubsecRound, Utc};
use std::{collections::HashMap, fmt};

/// One attempt of a command, the part of an executor that touches the store.
///
/// Changes are made only after loading the entire aggregate, so that the full context is understood:
/// 1. Load the aggregate: its snapshot and the events after it, applied in order to a new `Aggregate`.
/// 1. Compare the command's id with the events the load read: an event of this id means the command was applied
///    before and the attempt ends as a duplicate, with nothing decided, planned or written, and no query.
/// 1. Decide an inbound command on the loaded state: one event or an error (see [`Decide`]).
/// 1. Plan the follow-up tasks of the decision, when a [`TaskPlanner`] is set.
/// 1. Stamp the event: the command's ids from its [`Causation`], the time of this attempt and the application's
///    metadata.
/// 1. Persist the event with its tasks or, on an error, nothing.
/// 1. An attempt that wrote nothing (a rejection, a refused plan, a refused write) looks the command's id up in the
///    aggregate's journal: an id found there is the duplicate, whatever the attempt came to; otherwise the outcome stays.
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
    /// Right after the load the command's id is compared with the events the load read; an event of that id ends the
    /// attempt with [`AttemptError::Duplicate`] and the number of that event, before anything is decided, with no
    /// query. An accepted command reads nothing else for it.
    ///
    /// The command decides on the committed state ([`Decide::decide`]), synchronously: one event or a rejection
    /// ([`AttemptError::Rejected`]), with nothing written. With a planner, the decision is planned before the
    /// commit: the planner sees the committed state, a copy of it with the event applied (made for the planner only),
    /// the command, the event, the application's `metadata` and the `causation`; the attempt stamps the causation on
    /// every task and derives its id. A planner error refuses the command ([`AttemptError::TaskPlan`]) with nothing
    /// written. The event is stamped with the ids of `causation`, the time just before the commit (every attempt
    /// takes its own) and `metadata`. `Clone` of the aggregate must provide independent state.
    ///
    /// An attempt that wrote nothing (a rejection, a planner error or [`PersistenceError::Conflict`] of the commit)
    /// looks the command's id up in the aggregate's journal: an id found there, a repeat older than the events the
    /// load read or the same command written by another node, is [`AttemptError::Duplicate`] whatever the attempt came
    /// to. A failure of the lookup is the answer.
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
        if let Some(sequence) = aggregate_context.sequence_of_command(causation.command_id) {
            return Err(AttemptError::Duplicate { sequence });
        }
        // The planner's decision needs the command after `decide` consumed it: one owned clone, kept for the
        // planner, never a borrow across an await, so a command that is `Send` but not `Sync` keeps the future
        // `Send`.
        let (command, kept) = match &self.planning {
            Some(planning) => (planning.clone_command(&command), Some(command)),
            None => (command, None),
        };
        let event = match command.decide(aggregate_context.aggregate(), &self.rules) {
            Ok(event) => event,
            Err(rejection) => {
                return Err(self
                    .duplicate_or(key, causation.command_id, AttemptError::Rejected(rejection))
                    .await);
            }
        };
        let tasks = match (&self.planning, &kept) {
            (Some(planning), Some(command)) => {
                // The state the commit leaves, for the planner only: one copy of the state and of the event.
                let before = aggregate_context.aggregate();
                let mut after = before.clone();
                after.apply(event.clone());
                match planning.plan(id, key, before, &after, command, &event, &metadata, causation) {
                    Ok(tasks) => tasks,
                    Err(error) => {
                        return Err(self
                            .duplicate_or(key, causation.command_id, AttemptError::TaskPlan(error))
                            .await);
                    }
                }
            }
            _ => Vec::new(),
        };
        let stamp = EventStamp {
            command_id: causation.command_id,
            correlation_id: causation.correlation_id,
            recorded_at: Utc::now().trunc_subsecs(6),
            metadata,
        };
        match self.store.commit(vec![event], aggregate_context, stamp, &tasks).await {
            Ok(events) => Ok(CommitReport { events, tasks }),
            Err(PersistenceError::Conflict) => Err(self.duplicate_or(key, causation.command_id, AttemptError::Conflict).await),
            Err(error) => Err(error.into()),
        }
    }

    /// What an attempt that wrote nothing answers: the duplicate when the aggregate's journal holds an event of the
    /// command's id (a repeat older than the events the load read, or the same command written by another node),
    /// `outcome` otherwise. A failure of the lookup is the answer.
    async fn duplicate_or(
        &self,
        key: &str,
        command_id: CommandId,
        outcome: AttemptError<A::Rejection>,
    ) -> AttemptError<A::Rejection> {
        match self.store.sequence_of_command(key, command_id).await {
            Ok(Some(sequence)) => AttemptError::Duplicate { sequence },
            Ok(None) => outcome,
            Err(error) => error.into(),
        }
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
        journal::store::tests::{TestAggregate, TestCommands, TestService, every},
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
        assert_eq!(task.metadata()["command_id"], causation.command_id.to_string());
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

    /// Refuses every plan.
    struct Refusing;

    impl TaskPlanner<Tape> for Refusing {
        fn plan(&self, _: &Decision<'_, Tape>) -> Result<Vec<NewTask>, TaskPlanError> {
            Err(TaskPlanError::application("refused"))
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
        /// The lookup fails; the commit goes through.
        Lookup,
        /// The commit answers `Conflict` and writes nothing; the lookup fails.
        LookupAfterConflict,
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
                FailAt::Lookup | FailAt::LookupAfterConflict | FailAt::Commit => self.inner.load_aggregate(id).await,
            }
        }

        async fn sequence_of_command(&self, id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
            match self.at {
                FailAt::Lookup | FailAt::LookupAfterConflict => Err((self.fail)()),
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
                FailAt::LookupAfterConflict => Err(PersistenceError::Conflict),
                FailAt::Load | FailAt::Lookup => self.inner.commit(events, context, stamp, tasks).await,
            }
        }
    }

    /// The attempt is where the journal's error becomes the command's: each category of the port, from the load, from
    /// the commit and from the lookup of the command id (reached only by an attempt that wrote nothing: after a
    /// rejection, a planner error or a refused write), arrives as the `AttemptError` its `From` names, with the cause
    /// kept. Nothing is written in any case.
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
        // Where the store fails, the value of the command (13 is rejected) and whether the planner refuses it.
        let scenarios = [
            ("load", FailAt::Load, 5, false),
            ("commit", FailAt::Commit, 5, false),
            ("lookup after a rejection", FailAt::Lookup, 13, false),
            ("lookup after a planner error", FailAt::Lookup, 5, true),
            ("lookup after a refused write", FailAt::LookupAfterConflict, 5, false),
        ];
        for (scenario, at, value, refuse) in scenarios {
            for (fail, expected) in cases {
                let inner = mem_store();
                let store = FailingStore {
                    inner: inner.clone(),
                    fail,
                    at,
                };
                let mut attempt = CommandAttempt::new(store, ());
                if refuse {
                    attempt = attempt.with_task_planner(Recorder {
                        refuse: true,
                        ..Recorder::default()
                    });
                }
                let error = attempt.execute(&"e-1".into(), probe(value)).await.unwrap_err();
                let category = match &error {
                    AttemptError::Conflict => "conflict",
                    AttemptError::Connection(_) => "connection",
                    AttemptError::Deserialization(_) => "deserialization",
                    AttemptError::Unexpected(_) => "unexpected",
                    AttemptError::Rejected(_) | AttemptError::Duplicate { .. } | AttemptError::TaskPlan(_) => "other",
                };
                assert_eq!(category, expected, "{scenario}");
                if expected != "conflict" {
                    assert_eq!(error.to_string(), fail().to_string(), "{scenario}: the cause is kept");
                }
                assert!(
                    inner.load_events("e-1").await.unwrap().is_empty(),
                    "{scenario}: nothing was written"
                );
            }
        }
    }

    /// The command id and the event of the writer that commits first, once.
    type Rival<A> = Arc<Mutex<Option<(CommandId, <A as Aggregate>::Event)>>>;

    /// A store that counts the calls of an attempt. Its lookups fail when `lookup_fails`, so that a lookup the attempt
    /// should not make shows as an error; a commit with a `rival` first writes the rival's event under the rival's
    /// command id, as another writer between the load and the write, and then loses its own write to it.
    #[derive(Clone)]
    struct CountingStore<A: Aggregate> {
        inner: Mem<A>,
        loads: Arc<AtomicUsize>,
        lookups: Arc<AtomicUsize>,
        commits: Arc<AtomicUsize>,
        lookup_fails: bool,
        rival: Rival<A>,
    }

    impl<A: Aggregate> CountingStore<A> {
        fn new(inner: Mem<A>) -> Self {
            Self {
                inner,
                loads: Arc::default(),
                lookups: Arc::default(),
                commits: Arc::default(),
                lookup_fails: false,
                rival: Arc::default(),
            }
        }

        fn calls(&self) -> (usize, usize, usize) {
            let count = |counter: &AtomicUsize| counter.load(Ordering::SeqCst);
            (count(&self.loads), count(&self.lookups), count(&self.commits))
        }
    }

    impl<A: Aggregate> AggregateStore<A> for CountingStore<A> {
        type Context = <Mem<A> as AggregateStore<A>>::Context;

        async fn load_events(&self, id: &str) -> Result<Vec<crate::domain::event::EventEnvelope<A>>, PersistenceError> {
            self.inner.load_events(id).await
        }

        async fn load_aggregate(&self, id: &str) -> Result<Self::Context, PersistenceError> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.inner.load_aggregate(id).await
        }

        async fn sequence_of_command(&self, id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            if self.lookup_fails {
                return Err(PersistenceError::Connection("a lookup nobody expected".into()));
            }
            self.inner.sequence_of_command(id, command_id).await
        }

        async fn commit(
            &self,
            events: Vec<A::Event>,
            context: Self::Context,
            stamp: EventStamp,
            tasks: &[NewTask],
        ) -> Result<Vec<crate::domain::event::EventEnvelope<A>>, PersistenceError> {
            self.commits.fetch_add(1, Ordering::SeqCst);
            let rival = self.rival.lock().unwrap().take();
            if let Some((command_id, event)) = rival {
                let rival_context = self.inner.load_aggregate(&context.aggregate_id).await?;
                let rival_stamp = EventStamp {
                    command_id,
                    correlation_id: command_id,
                    ..stamp.clone()
                };
                self.inner.commit(vec![event], rival_context, rival_stamp, &[]).await?;
            }
            self.inner.commit(events, context, stamp, tasks).await
        }
    }

    /// A tape of snapshots every two events, the attempt on it and the ids of the commands that wrote the values.
    struct Snapshotted {
        store: CountingStore<Tape>,
        decided: Decided,
        planned: Before,
        attempt: CommandAttempt<Tape, CountingStore<Tape>>,
        ids: Vec<CommandId>,
    }

    impl Snapshotted {
        /// Runs one command per value on the aggregate `t-1` and counts nothing of them afterwards: the calls of the
        /// store, the decisions and the plans start from zero.
        async fn with_commands(values: &[u32]) -> Self {
            let store = CountingStore::new(mem_store::<Tape>().with_snapshots(every(2)));
            let (decided, planned) = (Decided::default(), Before::default());
            let attempt = CommandAttempt::new(store.clone(), decided.clone()).with_task_planner(planned.clone());
            let mut ids = Vec::new();
            for &value in values {
                let command_id = CommandId::generate();
                ids.push(command_id);
                attempt
                    .execute_with_metadata(&"t-1".into(), value, &chain_of(command_id), HashMap::new())
                    .await
                    .unwrap();
            }
            let counts = [&store.loads, &store.lookups, &store.commits];
            counts.iter().for_each(|counter| counter.store(0, Ordering::SeqCst));
            decided.lock().unwrap().clear();
            planned.0.lock().unwrap().clear();
            Self {
                store,
                decided,
                planned,
                attempt,
                ids,
            }
        }

        /// Runs `value` on `t-1` as the command `command_id`.
        async fn run(&self, value: u32, command_id: CommandId) -> Result<CommitReport<Tape>, AttemptError<Unlucky>> {
            self.attempt
                .execute_with_metadata(&"t-1".into(), value, &chain_of(command_id), HashMap::new())
                .await
        }

        /// What the journal and the snapshot hold: the events and the snapshot's position.
        async fn journal(&self) -> (usize, usize, Option<usize>) {
            let context = self.store.inner.load_aggregate("t-1").await.unwrap();
            (
                self.store.inner.load_events("t-1").await.unwrap().len(),
                context.last_sequence,
                context.snapshot_revision,
            )
        }

        fn decisions(&self) -> usize {
            self.decided.lock().unwrap().len()
        }

        fn plans(&self) -> usize {
            self.planned.0.lock().unwrap().len()
        }
    }

    fn chain_of(command_id: CommandId) -> Causation {
        Causation {
            command_id,
            correlation_id: command_id,
        }
    }

    /// A repeat whose event the load read is answered right after the load: nothing is decided, planned, written or
    /// looked up (a lookup would fail here), whichever of the events it is.
    #[tokio::test]
    async fn a_repeat_whose_event_the_load_read_is_a_duplicate_and_decides_plans_commits_and_looks_up_nothing() {
        let mut store = CountingStore::new(mem_store::<Tape>());
        store.lookup_fails = true;
        let (decided, planner) = (Decided::default(), Before::default());
        let attempt = CommandAttempt::new(store.clone(), decided.clone()).with_task_planner(planner.clone());
        let (first, second) = (CommandId::generate(), CommandId::generate());
        for (value, id) in [(1, first), (2, second)] {
            attempt
                .execute_with_metadata(&"t-1".into(), value, &chain_of(id), HashMap::new())
                .await
                .unwrap();
        }
        // The same id with another value: the id decides, not the content; the number is its own event's, not the last.
        let again = attempt
            .execute_with_metadata(&"t-1".into(), 5, &chain_of(first), HashMap::new())
            .await;
        assert!(matches!(again, Err(AttemptError::Duplicate { sequence: 1 })), "{again:?}");
        let again = attempt
            .execute_with_metadata(&"t-1".into(), 13, &chain_of(second), HashMap::new())
            .await;
        assert!(matches!(again, Err(AttemptError::Duplicate { sequence: 2 })), "{again:?}");
        assert_eq!(decided.lock().unwrap().len(), 2, "a duplicate is not decided");
        assert_eq!(planner.0.lock().unwrap().len(), 2, "a duplicate is not planned");
        assert_eq!(store.load_events("t-1").await.unwrap().len(), 2, "a duplicate is not written");
        assert_eq!(store.calls(), (4, 0, 2), "two loads for the repeats, no lookup, no write");
    }

    /// Events after the snapshot are in the load; a repeat of one of them is a duplicate before any decision, and one
    /// from before the snapshot is not.
    #[tokio::test]
    async fn only_the_events_after_the_snapshot_are_compared_with_the_command_id() {
        let rig = Snapshotted::with_commands(&[1, 2, 3]).await;
        assert_eq!(
            rig.run(9, rig.ids[2]).await.unwrap_err().to_string(),
            "command already applied as event 3"
        );
        assert_eq!((rig.decisions(), rig.plans(), rig.store.calls()), (0, 0, (1, 0, 0)));
    }

    /// A repeat older than the snapshot is decided like a new command; the attempt that writes nothing finds the id in
    /// the journal and answers the duplicate, not the rejection. The write the repeat would have made, with or without
    /// a snapshot, leaves the journal and the snapshot as they were.
    #[tokio::test]
    async fn a_repeat_older_than_the_snapshot_is_decided_and_recognised_by_the_attempt_that_wrote_nothing() {
        // Two events: the write of a third carries no snapshot; three events: it carries one.
        for values in [&[1, 2][..], &[1, 2, 3][..]] {
            let rig = Snapshotted::with_commands(values).await;
            let before = rig.journal().await;
            for (older, expected) in [(0, 1), (1, 2)] {
                let again = rig.run(5, rig.ids[older]).await;
                assert!(
                    matches!(&again, Err(AttemptError::Duplicate { sequence }) if *sequence == expected),
                    "{values:?}: {again:?}"
                );
            }
            assert_eq!(
                (rig.decisions(), rig.plans(), rig.store.calls()),
                (2, 2, (2, 2, 2)),
                "{values:?}: decided, planned, refused by the write and looked up"
            );
            assert_eq!(
                rig.journal().await,
                before,
                "{values:?}: the refused write left nothing, not a snapshot"
            );

            let rejected = rig.run(13, rig.ids[0]).await;
            assert!(
                matches!(rejected, Err(AttemptError::Duplicate { sequence: 1 })),
                "{values:?}: the id decides, not the rejection: {rejected:?}"
            );
            assert_eq!(
                (rig.decisions(), rig.plans(), rig.store.calls()),
                (3, 2, (3, 3, 2)),
                "{values:?}: a rejection is decided, not planned, not written; its lookup found the id"
            );
            assert_eq!(rig.journal().await, before);
        }
    }

    /// The same repeats when the planner refuses: the duplicate wins; a new command is refused as before.
    #[tokio::test]
    async fn a_planner_error_of_a_repeat_older_than_the_snapshot_is_the_duplicate_and_of_a_new_command_the_planner_error() {
        let rig = Snapshotted::with_commands(&[1, 2, 3]).await;
        let attempt = CommandAttempt::new(rig.store.clone(), Decided::default()).with_task_planner(Refusing);
        let again = attempt
            .execute_with_metadata(&"t-1".into(), 5, &chain_of(rig.ids[0]), HashMap::new())
            .await;
        assert!(matches!(again, Err(AttemptError::Duplicate { sequence: 1 })), "{again:?}");
        assert_eq!(rig.store.calls(), (1, 1, 0), "one load, one lookup, nothing written");
        let new = attempt
            .execute_with_metadata(&"t-1".into(), 5, &new_chain(), HashMap::new())
            .await;
        assert!(matches!(&new, Err(AttemptError::TaskPlan(_))), "{new:?}");
        assert_eq!(rig.store.calls(), (2, 2, 0));
        assert_eq!(rig.journal().await.0, 3, "nothing was written");
    }

    /// Another writer commits between the load and the write of the attempt. When it wrote this very command, the one
    /// run answers the duplicate with the number of its event; when it wrote another command, the conflict stays.
    #[tokio::test]
    async fn a_refused_write_whose_command_another_writer_wrote_is_the_duplicate_in_the_same_attempt() {
        let store = CountingStore::new(mem_store::<Tape>());
        let attempt = CommandAttempt::new(store.clone(), Decided::default());
        let command_id = CommandId::generate();
        *store.rival.lock().unwrap() = Some((command_id, Echoed(100)));
        let first = attempt
            .execute_with_metadata(&"t-1".into(), 1, &chain_of(command_id), HashMap::new())
            .await;
        assert!(matches!(first, Err(AttemptError::Duplicate { sequence: 1 })), "{first:?}");
        assert_eq!(store.calls(), (1, 1, 1), "one load, one write, one lookup");
        assert_eq!(store.load_events("t-1").await.unwrap().len(), 1, "only the rival's event");

        *store.rival.lock().unwrap() = Some((CommandId::generate(), Echoed(200)));
        let other = attempt
            .execute_with_metadata(&"t-1".into(), 2, &new_chain(), HashMap::new())
            .await;
        assert!(matches!(other, Err(AttemptError::Conflict)), "{other:?}");
        assert_eq!(store.calls(), (2, 2, 2));
        assert_eq!(store.load_events("t-1").await.unwrap().len(), 2, "only the rival's events");
    }

    /// A store whose commits fail with `fail()` after counting themselves on the counting store under it; everything else
    /// is that store's.
    #[derive(Clone)]
    struct FailingCommits {
        inner: CountingStore<Echo>,
        fail: fn() -> PersistenceError,
    }

    impl AggregateStore<Echo> for FailingCommits {
        type Context = <Mem<Echo> as AggregateStore<Echo>>::Context;

        async fn load_events(&self, id: &str) -> Result<Vec<crate::domain::event::EventEnvelope<Echo>>, PersistenceError> {
            self.inner.load_events(id).await
        }

        async fn load_aggregate(&self, id: &str) -> Result<Self::Context, PersistenceError> {
            self.inner.load_aggregate(id).await
        }

        async fn sequence_of_command(&self, id: &str, command_id: CommandId) -> Result<Option<usize>, PersistenceError> {
            self.inner.sequence_of_command(id, command_id).await
        }

        async fn commit(
            &self,
            _: Vec<Echoed>,
            _: Self::Context,
            _: EventStamp,
            _: &[NewTask],
        ) -> Result<Vec<crate::domain::event::EventEnvelope<Echo>>, PersistenceError> {
            self.inner.commits.fetch_add(1, Ordering::SeqCst);
            Err((self.fail)())
        }
    }

    /// Only a refused write is looked up: a commit that fails in any other way has an unknown outcome (the event may be
    /// written), so the attempt hands its error on as it is, with no lookup, whatever the category.
    #[tokio::test]
    async fn a_commit_that_fails_otherwise_than_by_a_conflict_is_handed_on_without_a_lookup() {
        type Case = (fn() -> PersistenceError, &'static str);
        let cases: [Case; 4] = [
            (|| PersistenceError::Connection("down".into()), "connection"),
            (|| PersistenceError::Deserialization("json".into()), "deserialization"),
            (|| PersistenceError::Unexpected("timeout".into()), "unexpected"),
            (|| PersistenceError::SequenceGap { expected: 2, found: 5 }, "unexpected"),
        ];
        for (fail, expected) in cases {
            let counting = CountingStore::new(mem_store());
            let attempt = CommandAttempt::new(
                FailingCommits {
                    inner: counting.clone(),
                    fail,
                },
                (),
            )
            .with_task_planner(Recorder::default());
            let error = attempt.execute(&"e-1".into(), probe(5)).await.unwrap_err();
            let category = match &error {
                AttemptError::Connection(_) => "connection",
                AttemptError::Deserialization(_) => "deserialization",
                AttemptError::Unexpected(_) => "unexpected",
                AttemptError::Rejected(_)
                | AttemptError::Duplicate { .. }
                | AttemptError::TaskPlan(_)
                | AttemptError::Conflict => "other",
            };
            assert_eq!(category, expected, "{error}");
            assert_eq!(error.to_string(), fail().to_string(), "the cause is kept");
            assert_eq!(counting.calls(), (1, 0, 1), "{expected}: one load, one commit, no lookup");
        }
    }

    /// The price of the check: an accepted command loads once, writes once and looks nothing up, first on its
    /// aggregate or later, with a planner and with snapshots.
    #[tokio::test]
    async fn an_accepted_command_makes_no_lookup() {
        let rig = Snapshotted::with_commands(&[]).await;
        for (number, value) in (1..=5).zip(1..) {
            rig.run(value, CommandId::generate()).await.unwrap();
            assert_eq!(rig.store.calls(), (number, 0, number), "command {number}");
        }
        assert_eq!(rig.plans(), 5);
        assert_eq!(rig.journal().await.0, 5);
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

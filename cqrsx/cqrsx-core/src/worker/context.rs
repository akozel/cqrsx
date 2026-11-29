//! What a task handler gets besides its task: the context of the attempt ([`TaskContext`]: the attempt, the pause of its
//! retry, the dependencies) and the one command it may run ([`TaskCommand`]), which the command executors of the
//! application ([`Executors`]) carry out.
use crate::{
    command::{CommandError, CommandExecutor, CommitReport, metadata::CommandMetadata},
    domain::{aggregate::Aggregate, command::CommandId},
    task::attempt::TaskAttempt,
    worker::dependencies::{Dependencies, MissingDependency},
};
use std::{
    any::{Any, TypeId, type_name},
    collections::HashMap,
    fmt,
    future::Future,
    pin::Pin,
    sync::Arc,
    time::Duration,
};
use thiserror::Error;
use uuid::Uuid;

/// What a task handler gets besides its task, for one attempt.
///
/// - [`task_id`](Self::task_id) and [`attempt`](Self::attempt): the task's stable id (an idempotency key), the claim
///   number, the format and the metadata; no lease credentials.
/// - [`retry_pause`](Self::retry_pause): the pause the executor applies if this attempt answers
///   [`TaskResult::Retry`](super::TaskResult::Retry).
/// - [`dependency`](Self::dependency): what the assembly provided, by type.
///
/// The command of the task is a value of its own, [`TaskCommand`].
///
/// The runtime builds one per attempt; [`new`](Self::new) builds one for calling a handler outside it, in its tests:
///
/// ```
/// use cqrsx_core::task::{attempt::TaskAttempt, Task};
/// use cqrsx_core::worker::context::TaskContext;
/// use serde::Serialize;
/// use std::time::Duration;
///
/// #[derive(Serialize)]
/// struct Ping {}
/// impl Task for Ping {
///     const TYPE: &'static str = "ping";
///     const VERSION: i32 = 1;
/// }
///
/// let attempt = TaskAttempt::try_first(&Ping {}, serde_json::json!({}))?;
/// let id = attempt.task_id();
/// let ctx = TaskContext::new(attempt, Duration::from_secs(1));
/// assert_eq!((ctx.task_id(), ctx.attempt().number(), ctx.retry_pause()), (id, 1, Duration::from_secs(1)));
/// assert!(ctx.dependency::<String>().is_err());
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use]
pub struct TaskContext {
    attempt: Arc<TaskAttempt>,
    retry_pause: Duration,
    dependencies: Dependencies,
}

impl TaskContext {
    /// A context for `attempt`, whose retry would wait `retry_pause`, with no dependencies.
    pub fn new(attempt: TaskAttempt, retry_pause: Duration) -> Self {
        Self {
            attempt: Arc::new(attempt),
            retry_pause,
            dependencies: Dependencies::default(),
        }
    }

    /// The context the dispatcher builds for one attempt, with what it holds for every handler.
    pub(crate) fn from_parts(attempt: Arc<TaskAttempt>, retry_pause: Duration, dependencies: Dependencies) -> Self {
        Self {
            attempt,
            retry_pause,
            dependencies,
        }
    }

    /// The same context with `dependencies`.
    pub fn with_dependencies(mut self, dependencies: Dependencies) -> Self {
        self.dependencies = dependencies;
        self
    }

    /// The stable id of the task, the same on every attempt.
    pub fn task_id(&self) -> Uuid {
        self.attempt.task_id()
    }

    /// The attempt: its number, the task's format, payload and metadata.
    pub fn attempt(&self) -> &TaskAttempt {
        &self.attempt
    }

    /// The pause the executor applies if this attempt answers retry: the policy of the task's type (the queue's
    /// redelivery backoff with the default policy), chosen before the handler runs. What a handler reports of its retry
    /// (an activity feed) reads it here.
    pub fn retry_pause(&self) -> Duration {
        self.retry_pause
    }

    /// The dependency of type `T` the assembly provided.
    pub fn dependency<T: ?Sized + 'static>(&self) -> Result<&T, MissingDependency> {
        self.dependencies.get::<T>().ok_or(MissingDependency(type_name::<T>()))
    }
}

impl fmt::Debug for TaskContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskContext")
            .field("task_id", &self.attempt.task_id())
            .field("attempt", &self.attempt.number())
            .field("retry_pause", &self.retry_pause)
            .finish_non_exhaustive()
    }
}

/// The one command a task handler runs, for one attempt of its task.
///
/// A task is delivered at least once, so its handler can run again for the same task. The command carries the id of the
/// task as its command id, the same on every delivery: the aggregate applies the command once, and a delivery after
/// that is answered [`CommandError::Duplicate`], which [`TaskResult::from`](super::TaskResult) turns into "done". The
/// command continues the chain of the task ([`CommandMetadata::from_task`]): it has the task's correlation id. A
/// handler takes the value by value and [`execute`](Self::execute) consumes it, so a second command does not compile;
/// two commands to two aggregates are two tasks planned from one event. The assembly provides the executor of every
/// aggregate type ([`TaskHandlers::executor`](super::handlers::TaskHandlers::executor)); the dispatcher creates the
/// value once per attempt.
///
/// A handler runs its command once:
///
/// ```
/// # use cqrsx_core::{
/// #     command::{CommandError, CommandExecutor, CommitReport, metadata::CommandMetadata},
/// #     domain::{aggregate::Aggregate, command::{CommandId, Decide}, event::Events},
/// #     task::{Task, attempt::TaskAttempt},
/// #     worker::context::{Executors, TaskCommand},
/// # };
/// # use serde::{Deserialize, Serialize};
/// # use std::sync::Arc;
/// # #[derive(Default, Serialize, Deserialize)]
/// # struct Ledger;
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # struct Recorded;
/// # impl Events for Recorded {
/// #     fn event_type(&self) -> &'static str { "Recorded" }
/// #     fn event_version(&self) -> &'static str { "1" }
/// # }
/// # #[derive(Debug, thiserror::Error)]
/// # #[error("refused")]
/// # struct Refused;
/// # impl Decide<Ledger> for String {
/// #     fn decide(self, _: &Ledger, _: &()) -> Result<Recorded, Refused> { Ok(Recorded) }
/// # }
/// # impl Aggregate for Ledger {
/// #     const TYPE: &'static str = "Ledger";
/// #     type Id = String;
/// #     type Command = String;
/// #     type Event = Recorded;
/// #     type Rejection = Refused;
/// #     type Rules = ();
/// #     fn apply(&mut self, _: Recorded) {}
/// # }
/// # struct Accepting;
/// # impl CommandExecutor<Ledger> for Accepting {
/// #     async fn execute_with_metadata(
/// #         &self, _: &String, _: CommandId, _: String, _: CommandMetadata,
/// #     ) -> Result<CommitReport<Ledger>, CommandError<Refused>> {
/// #         Ok(CommitReport::default())
/// #     }
/// # }
/// # #[derive(Serialize)]
/// # struct Ping {}
/// # impl Task for Ping {
/// #     const TYPE: &'static str = "ping";
/// #     const VERSION: i32 = 1;
/// # }
/// let attempt = TaskAttempt::try_first(&Ping {}, serde_json::json!({}))?;
/// let executors = Executors::default().register::<Ledger, _>(Arc::new(Accepting))?;
/// let command = TaskCommand::new(&attempt, executors);
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// runtime.block_on(async {
///     assert!(command.execute::<Ledger>(&"fox".to_owned(), "record".to_owned()).await.is_ok());
/// });
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
///
/// A second command of one task does not compile, because `execute` consumed the value. The same code as above with
/// one more call:
///
/// ```compile_fail,E0382
/// # use cqrsx_core::{
/// #     command::{CommandError, CommandExecutor, CommitReport, metadata::CommandMetadata},
/// #     domain::{aggregate::Aggregate, command::{CommandId, Decide}, event::Events},
/// #     task::{Task, attempt::TaskAttempt},
/// #     worker::context::{Executors, TaskCommand},
/// # };
/// # use serde::{Deserialize, Serialize};
/// # use std::sync::Arc;
/// # #[derive(Default, Serialize, Deserialize)]
/// # struct Ledger;
/// # #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
/// # struct Recorded;
/// # impl Events for Recorded {
/// #     fn event_type(&self) -> &'static str { "Recorded" }
/// #     fn event_version(&self) -> &'static str { "1" }
/// # }
/// # #[derive(Debug, thiserror::Error)]
/// # #[error("refused")]
/// # struct Refused;
/// # impl Decide<Ledger> for String {
/// #     fn decide(self, _: &Ledger, _: &()) -> Result<Recorded, Refused> { Ok(Recorded) }
/// # }
/// # impl Aggregate for Ledger {
/// #     const TYPE: &'static str = "Ledger";
/// #     type Id = String;
/// #     type Command = String;
/// #     type Event = Recorded;
/// #     type Rejection = Refused;
/// #     type Rules = ();
/// #     fn apply(&mut self, _: Recorded) {}
/// # }
/// # struct Accepting;
/// # impl CommandExecutor<Ledger> for Accepting {
/// #     async fn execute_with_metadata(
/// #         &self, _: &String, _: CommandId, _: String, _: CommandMetadata,
/// #     ) -> Result<CommitReport<Ledger>, CommandError<Refused>> {
/// #         Ok(CommitReport::default())
/// #     }
/// # }
/// # #[derive(Serialize)]
/// # struct Ping {}
/// # impl Task for Ping {
/// #     const TYPE: &'static str = "ping";
/// #     const VERSION: i32 = 1;
/// # }
/// let attempt = TaskAttempt::try_first(&Ping {}, serde_json::json!({}))?;
/// let executors = Executors::default().register::<Ledger, _>(Arc::new(Accepting))?;
/// let command = TaskCommand::new(&attempt, executors);
/// let runtime = tokio::runtime::Builder::new_current_thread().build()?;
/// runtime.block_on(async {
///     assert!(command.execute::<Ledger>(&"fox".to_owned(), "record".to_owned()).await.is_ok());
///     let again = command.execute::<Ledger>(&"fox".to_owned(), "record".to_owned()).await;
/// });
/// # Ok::<(), Box<dyn std::error::Error>>(())
/// ```
#[must_use = "a task's command runs only when it is executed"]
pub struct TaskCommand {
    command_id: CommandId,
    metadata: CommandMetadata,
    executors: Executors,
}

impl TaskCommand {
    /// The command of `attempt`, which the dispatcher creates once per attempt, with the executors of the application.
    pub(crate) fn of(attempt: &TaskAttempt, executors: Executors) -> Self {
        Self {
            command_id: CommandId::from(attempt.task_id()),
            metadata: CommandMetadata::from_task(attempt),
            executors,
        }
    }

    /// The command of `attempt` over `executors`, to call a handler outside the runtime, in its tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn new(attempt: &TaskAttempt, executors: Executors) -> Self {
        Self::of(attempt, executors)
    }

    /// The same command with the application's `entries` added to its metadata, which every event of the command
    /// stores; a key given again replaces the earlier value. The command's chain does not change.
    pub fn with_metadata<K: Into<String>, V: Into<String>>(mut self, entries: impl IntoIterator<Item = (K, V)>) -> Self {
        self.metadata = self.metadata.with_entries(entries);
        self
    }

    /// Runs `command` on the aggregate `id` with the executor of `A`, under the id of the task, and consumes the
    /// value. The answer converts into the task's result ([`TaskResult::from`](super::TaskResult)). Without an
    /// executor of `A` the command does not run: the answer is `Unavailable` and the missing executor is logged.
    pub async fn execute<A: Aggregate + 'static>(
        self,
        id: &A::Id,
        command: A::Command,
    ) -> Result<CommitReport<A>, CommandError<A::Rejection>> {
        let Some(executor) = self.executors.get::<A>() else {
            crate::diagnostics::log_missing_executor(A::TYPE);
            return Err(CommandError::Unavailable);
        };
        executor.run(id, self.command_id, command, self.metadata).await
    }
}

/// The id of the command and the keys of the application's metadata, never its values.
impl fmt::Debug for TaskCommand {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut keys: Vec<_> = self.metadata.entries().keys().collect();
        keys.sort();
        f.debug_struct("TaskCommand")
            .field("command_id", &self.command_id)
            .field("metadata_keys", &keys)
            .finish_non_exhaustive()
    }
}

type Answer<A> = Result<CommitReport<A>, CommandError<<A as Aggregate>::Rejection>>;
type AnswerFuture<'a, A> = Pin<Box<dyn Future<Output = Answer<A>> + Send + 'a>>;

/// A command executor of `A` behind one type: one allocation per command.
pub(crate) trait ErasedExecutor<A: Aggregate + 'static>: Send + Sync {
    fn run<'a>(
        &'a self,
        id: &'a A::Id,
        command_id: CommandId,
        command: A::Command,
        metadata: CommandMetadata,
    ) -> AnswerFuture<'a, A>;
}

impl<A: Aggregate + 'static, E: CommandExecutor<A>> ErasedExecutor<A> for E {
    fn run<'a>(
        &'a self,
        id: &'a A::Id,
        command_id: CommandId,
        command: A::Command,
        metadata: CommandMetadata,
    ) -> AnswerFuture<'a, A> {
        Box::pin(self.execute_with_metadata(id, command_id, command, metadata))
    }
}

/// The command executors task handlers run commands with ([`TaskCommand::execute`]), one per aggregate type: the
/// assembly fills it ([`TaskHandlers::executor`](super::handlers::TaskHandlers::executor)). A clone is cheap (`Arc`).
#[derive(Clone, Default)]
pub struct Executors(Arc<HashMap<TypeId, Arc<dyn Any + Send + Sync>>>);

impl Executors {
    /// `executor` for the commands of `A`; a second executor of one aggregate type is refused, as a second executor
    /// would order nothing with the first.
    pub fn register<A: Aggregate + 'static, E: CommandExecutor<A> + 'static>(
        mut self,
        executor: Arc<E>,
    ) -> Result<Self, ExecutorTwice> {
        let executors = Arc::make_mut(&mut self.0);
        if executors.contains_key(&TypeId::of::<A>()) {
            return Err(ExecutorTwice(A::TYPE));
        }
        let erased: Arc<dyn ErasedExecutor<A>> = executor;
        executors.insert(TypeId::of::<A>(), Arc::new(erased));
        Ok(self)
    }

    /// The executor of `A`, if one is registered: what `TaskCommand::execute` and the framework's `execute` run.
    pub(crate) fn get<A: Aggregate + 'static>(&self) -> Option<&Arc<dyn ErasedExecutor<A>>> {
        self.0.get(&TypeId::of::<A>())?.downcast_ref()
    }
}

impl fmt::Debug for Executors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Executors").field("count", &self.0.len()).finish()
    }
}

/// A second command executor of one aggregate type.
#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
#[error("the command executor of the aggregate type `{0}` is registered twice")]
pub struct ExecutorTwice(pub &'static str);

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        domain::{command::Decide, event::Events},
        task::format::TaskFormat,
        worker::test_support::DummyTask,
    };
    use serde::{Deserialize, Serialize};
    use serde_json::json;
    use std::sync::Mutex;

    /// A ledger that records whatever it is told.
    #[derive(Default, Serialize, Deserialize)]
    struct Ledger;

    #[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
    struct Recorded;

    impl Events for Recorded {
        fn event_type(&self) -> &'static str {
            "Recorded"
        }
        fn event_version(&self) -> &'static str {
            "1"
        }
    }

    #[derive(Debug, thiserror::Error)]
    #[error("refused")]
    struct Refused;

    #[derive(Clone, Debug, PartialEq)]
    struct Record(u8);

    impl Decide<Ledger> for Record {
        fn decide(self, _: &Ledger, _: &()) -> Result<Recorded, Refused> {
            Ok(Recorded)
        }
    }

    impl Aggregate for Ledger {
        const TYPE: &'static str = "Ledger";
        type Id = String;
        type Command = Record;
        type Event = Recorded;
        type Rejection = Refused;
        type Rules = ();

        fn apply(&mut self, _: Recorded) {}
    }

    /// The id of the aggregate, the id of the command, the command and the metadata of one command.
    type Call = (String, CommandId, Record, CommandMetadata);

    /// Answers every command with `answer` and records the id, the command and the metadata it got.
    struct Scripted {
        answer: fn() -> Answer<Ledger>,
        calls: Mutex<Vec<Call>>,
    }

    impl Scripted {
        fn new(answer: fn() -> Answer<Ledger>) -> Arc<Self> {
            Arc::new(Self {
                answer,
                calls: Mutex::new(Vec::new()),
            })
        }
    }

    impl CommandExecutor<Ledger> for Scripted {
        async fn execute_with_metadata(
            &self,
            id: &String,
            command_id: CommandId,
            command: Record,
            metadata: CommandMetadata,
        ) -> Answer<Ledger> {
            self.calls.lock().unwrap().push((id.clone(), command_id, command, metadata));
            (self.answer)()
        }
    }

    fn attempt(metadata: serde_json::Value) -> TaskAttempt {
        TaskAttempt::try_new(Uuid::new_v4(), TaskFormat::of::<DummyTask>(), json!({}), metadata, 3).unwrap()
    }

    fn record() -> Record {
        Record(7)
    }

    #[test]
    fn a_context_tells_the_handler_its_task_its_attempt_and_the_pause_of_its_retry() {
        let attempt = attempt(json!({ "correlation_id": "corr-q" }));
        let id = attempt.task_id();
        let ctx = TaskContext::new(attempt, Duration::from_millis(1500));
        assert_eq!(ctx.task_id(), id);
        assert_eq!(ctx.attempt().number(), 3);
        assert_eq!(ctx.attempt().format(), &TaskFormat::of::<DummyTask>());
        assert_eq!(ctx.attempt().metadata(), &json!({ "correlation_id": "corr-q" }));
        assert_eq!(ctx.retry_pause(), Duration::from_millis(1500));
        let rendered = format!("{ctx:?}");
        assert!(
            rendered.contains(&id.to_string()) && rendered.contains("attempt: 3"),
            "{rendered}"
        );
        assert!(!rendered.contains("corr-q"), "no metadata in diagnostics: {rendered}");
    }

    #[test]
    fn a_dependency_nobody_provided_is_named_in_the_error() {
        let ctx = TaskContext::new(attempt(json!({})), Duration::ZERO);
        assert_eq!(ctx.dependency::<String>(), Err(MissingDependency("alloc::string::String")));
        let ctx = ctx.with_dependencies(Dependencies::default().provide(Arc::new(String::from("fox"))));
        assert_eq!(ctx.dependency::<String>().map(String::as_str), Ok("fox"));
    }

    fn executors(executor: &Arc<Scripted>) -> Executors {
        Executors::default().register::<Ledger, _>(executor.clone()).unwrap()
    }

    #[tokio::test]
    async fn the_command_of_a_task_has_the_id_of_the_task_and_continues_its_chain() {
        let correlation_id = CommandId::generate();
        let attempt = attempt(json!({ "correlation_id": correlation_id.to_string() }));
        let task_id = attempt.task_id();
        let executor = Scripted::new(|| Ok(CommitReport::default()));
        let command = TaskCommand::new(&attempt, executors(&executor));
        assert!(command.execute::<Ledger>(&"fox".to_owned(), record()).await.is_ok());
        let calls = executor.calls.lock().unwrap();
        let [(id, command_id, sent, metadata)] = &calls[..] else {
            panic!("one command: {calls:?}");
        };
        assert_eq!((id.as_str(), sent), ("fox", &record()));
        assert_eq!(*command_id, CommandId::from(task_id));
        assert_ne!(*command_id, correlation_id);
        assert_eq!(metadata.correlation_id(), Some(correlation_id));
        let causation = metadata.causation(*command_id);
        assert_eq!(
            (causation.command_id, causation.correlation_id),
            (*command_id, correlation_id)
        );
        assert!(metadata.entries().is_empty());
    }

    #[tokio::test]
    async fn the_command_of_a_task_without_a_valid_correlation_id_starts_the_chain_with_the_id_of_the_task() {
        for metadata in [
            json!({}),
            json!({ "correlation_id": 42 }),
            json!({ "correlation_id": "not-a-uuid" }),
        ] {
            let attempt = attempt(metadata);
            let task_id = CommandId::from(attempt.task_id());
            let executor = Scripted::new(|| Ok(CommitReport::default()));
            let command = TaskCommand::new(&attempt, executors(&executor));
            assert!(command.execute::<Ledger>(&"fox".to_owned(), record()).await.is_ok());
            let calls = executor.calls.lock().unwrap();
            let [(_, command_id, _, metadata)] = &calls[..] else {
                panic!("one command: {calls:?}");
            };
            let causation = metadata.causation(*command_id);
            assert_eq!((*command_id, causation.correlation_id), (task_id, task_id));
        }
    }

    #[tokio::test]
    async fn a_redelivery_carries_the_same_command_id_and_another_task_with_the_same_content_a_different_one() {
        let executor = Scripted::new(|| Ok(CommitReport::default()));
        let first = attempt(json!({}));
        let second = attempt(json!({}));
        let redelivery = TaskAttempt::try_new(
            first.task_id(),
            first.format().clone(),
            first.payload().clone(),
            first.metadata().clone(),
            first.number() + 1,
        )
        .unwrap();
        for attempt in [&first, &redelivery, &second] {
            let command = TaskCommand::new(attempt, executors(&executor));
            assert!(command.execute::<Ledger>(&"fox".to_owned(), record()).await.is_ok());
        }
        let ids: Vec<_> = executor
            .calls
            .lock()
            .unwrap()
            .iter()
            .map(|(_, command_id, ..)| *command_id)
            .collect();
        assert_eq!(ids[0], ids[1], "the same task, the same command id on every delivery");
        assert_ne!(ids[0], ids[2], "another task, another command id");
    }

    #[tokio::test]
    async fn the_metadata_of_the_application_reaches_the_executor_and_leaves_the_chain_unchanged() {
        let correlation_id = CommandId::generate();
        let attempt = attempt(json!({ "correlation_id": correlation_id.to_string() }));
        let executor = Scripted::new(|| Ok(CommitReport::default()));
        let command = TaskCommand::new(&attempt, executors(&executor))
            .with_metadata([("trace_id", "t-1"), ("channel", "ui")])
            .with_metadata([("channel", "api")]);
        assert!(command.execute::<Ledger>(&"fox".to_owned(), record()).await.is_ok());
        let calls = executor.calls.lock().unwrap();
        let [(_, command_id, _, metadata)] = &calls[..] else {
            panic!("one command: {calls:?}");
        };
        assert_eq!(*command_id, CommandId::from(attempt.task_id()));
        assert_eq!(metadata.correlation_id(), Some(correlation_id));
        assert_eq!(
            metadata.entries(),
            &HashMap::from([
                ("trace_id".to_owned(), "t-1".to_owned()),
                ("channel".to_owned(), "api".to_owned())
            ])
        );
    }

    #[test]
    fn a_command_prints_its_id_and_the_keys_of_its_metadata_but_not_the_values() {
        let attempt = attempt(json!({}));
        let command =
            TaskCommand::new(&attempt, Executors::default()).with_metadata([("trace_id", "secret-value"), ("channel", "ui")]);
        let rendered = format!("{command:?}");
        assert_eq!(
            rendered,
            format!(
                "TaskCommand {{ command_id: {:?}, metadata_keys: [\"channel\", \"trace_id\"], .. }}",
                CommandId::from(attempt.task_id())
            )
        );
        assert!(!rendered.contains("secret-value"), "{rendered}");
    }

    #[tokio::test]
    async fn the_executor_of_each_aggregate_type_runs_its_commands_and_a_second_one_is_refused() {
        let accepted = Scripted::new(|| Ok(CommitReport::default()));
        let rejected = Scripted::new(|| Err(CommandError::Conflict));
        let executors = Executors::default().register::<Ledger, _>(accepted.clone()).unwrap();
        assert_eq!(
            executors.clone().register::<Ledger, _>(rejected.clone()).unwrap_err(),
            ExecutorTwice("Ledger")
        );
        assert_eq!(
            ExecutorTwice("Ledger").to_string(),
            "the command executor of the aggregate type `Ledger` is registered twice"
        );
        assert_eq!(format!("{executors:?}"), "Executors { count: 1 }");
        let command = TaskCommand::new(&attempt(json!({})), executors);
        let answer = command.execute::<Ledger>(&"fox".to_owned(), record()).await.unwrap();
        assert!(answer.events.is_empty() && answer.tasks.is_empty());
        assert_eq!(accepted.calls.lock().unwrap().len(), 1);
        assert!(rejected.calls.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn without_an_executor_of_its_aggregate_type_a_command_is_unavailable_and_logged_once_without_ids() {
        let command = TaskCommand::new(&attempt(json!({})), Executors::default());
        let (answer, log) =
            crate::diagnostics::test_support::capture(command.execute::<Ledger>(&"private_id".to_owned(), record())).await;
        assert!(matches!(answer, Err(CommandError::Unavailable)));
        assert_eq!(log.matches("no command executor for the task's command").count(), 1, "{log}");
        assert!(log.contains("aggregate_type=\"Ledger\""), "{log}");
        assert!(!log.contains("private_id"), "{log}");
    }
}

//! The check of the stored formats when a framework is built: the journal of every aggregate type the modules name is
//! asked which formats it holds, and a format the events of the type do not list refuses the build; the queue is asked
//! which formats of tasks may still run, and a version of a task type the build handles that it has no handler for
//! refuses it too.
use super::BuildError;
#[cfg(feature = "event-store-postgres")]
use crate::postgres::event_repository::PostgresEventRepository;
use crate::{
    diagnostics::{log_stored_formats, log_stored_task_formats},
    views::PersistenceFuture,
};
use cqrsx_core::{
    domain::aggregate::Aggregate,
    journal::{PersistenceError, check::FormatCheck},
    task::format::TaskFormat,
    worker::queue::{TaskProcessingError, check::TaskFormatCheck},
};
#[cfg(feature = "test-utils")]
use cqrsx_core::{
    journal::check::check_formats,
    memory::{event_repository::MemoryEventRepository, task_queue::MemoryTaskQueue},
    worker::queue::check::check_task_formats,
};
use std::time::Duration;

/// Where the build reads the stored formats of a journal from, one line per store: the journal in memory, or the journal
/// in PostgreSQL over the connection that asked for the schema, so that the check opens no connection of its own.
pub(crate) enum FormatSource<'s> {
    #[cfg(feature = "test-utils")]
    Memory(&'s MemoryEventRepository),
    #[cfg(feature = "event-store-postgres")]
    Postgres {
        journal: &'s PostgresEventRepository,
        connection: &'s mut sqlx::PgConnection,
    },
}

impl FormatSource<'_> {
    /// What the build reads of the stored formats of the journal of `A`.
    async fn check_formats<A: Aggregate>(&mut self) -> Result<FormatCheck, PersistenceError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(journal) => check_formats::<A>(*journal).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres { journal, connection } => {
                journal.stored_formats_over::<A>(connection).await.map(FormatCheck::of::<A>)
            }
        }
    }
}

/// The journal of one aggregate type, its type erased: what an aggregate or a view of a module gives the framework so
/// that the build checks the stored formats of every type once.
#[derive(Clone, Copy)]
pub(crate) struct JournalChecker {
    pub(crate) aggregate_type: &'static str,
    formats: for<'a, 's> fn(&'a mut FormatSource<'s>) -> PersistenceFuture<'a, FormatCheck>,
}

impl JournalChecker {
    /// The journal of `A`.
    pub(crate) fn of<A: Aggregate + 'static>() -> Self {
        Self {
            aggregate_type: A::TYPE,
            formats: |source| Box::pin(source.check_formats::<A>()),
        }
    }
}

/// Asks `journal` for the stored formats of every type of `checkers`, in order; the first type whose journal holds a
/// format its events do not list refuses the build, naming every such format of the type. A type that passes is logged
/// once.
pub(crate) async fn check_stored_formats(journal: &mut FormatSource<'_>, checkers: &[JournalChecker]) -> Result<(), BuildError> {
    for checker in checkers {
        let aggregate_type = checker.aggregate_type;
        let check = (checker.formats)(journal)
            .await
            .map_err(|source| BuildError::StoredFormats { aggregate_type, source })?;
        if !check.is_readable() {
            return Err(BuildError::UnreadableFormats {
                aggregate_type: check.aggregate_type,
                formats: check.unreadable,
            });
        }
        log_stored_formats(&check);
    }
    Ok(())
}

/// Where the build reads the formats of the tasks from, one line per store: the queue in memory, or the queue in
/// PostgreSQL over the connection that asked for the schema.
pub(crate) enum TaskFormatSource<'s> {
    #[cfg(feature = "test-utils")]
    Memory(&'s MemoryTaskQueue),
    #[cfg(feature = "event-store-postgres")]
    Postgres(&'s mut sqlx::PgConnection),
}

impl TaskFormatSource<'_> {
    /// The formats of the tasks that may still run, compared with `handled`.
    async fn check(&mut self, handled: &[TaskFormat], failed_within: Duration) -> Result<TaskFormatCheck, TaskProcessingError> {
        match self {
            #[cfg(feature = "test-utils")]
            Self::Memory(queue) => check_task_formats(*queue, handled, failed_within).await,
            #[cfg(feature = "event-store-postgres")]
            Self::Postgres(connection) => {
                let stored = crate::postgres::task_queue::stored_formats::stored_formats_over(connection, failed_within).await?;
                Ok(TaskFormatCheck::of(stored, handled))
            }
        }
    }
}

/// Asks the queue once for the formats of the tasks that may still run and compares them with `handled`, the formats
/// the build has handlers for. A version of a task type the build handles that it has no handler for refuses the build,
/// naming every such format; formats of other types are logged once. A build without handlers does not ask.
pub(crate) async fn check_stored_task_formats(
    queue: &mut TaskFormatSource<'_>,
    handled: &[TaskFormat],
    failed_within: Duration,
) -> Result<(), BuildError> {
    if handled.is_empty() {
        return Ok(());
    }
    let check = queue
        .check(handled, failed_within)
        .await
        .map_err(|source| BuildError::StoredTaskFormats { source })?;
    if !check.is_handled() {
        return Err(BuildError::TasksWithoutHandler {
            formats: check.without_handler,
        });
    }
    log_stored_task_formats(&check);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Cqrsx,
        build::assembly::named_journals,
        memory::InMemory,
        module::Module,
        process::FailureCause,
        settings::Settings,
        setup::{Setup, SetupError},
        test_support::{Book, SeatTaken, Show, Wallet},
    };
    use cqrsx_core::{
        domain::{
            command::Decide,
            event::{EventEnvelope, Events, Step, Stored, event},
        },
        journal::repository::{EventRepository, StoredFormat},
        memory::{event_repository::MemoryEventRepository, task_queue::MemoryTaskQueue},
        reactions::{Decided, Reactions, Then},
        testing::stored::stored_history,
        view::View,
        worker::queue::{StoredTaskFormat, StoredTaskStatus, check::TaskFormatCheck},
    };
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[event(name = "boarded", version = 1, test = false)]
    struct BoardedV1 {
        gate: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "boarded", version = 2, previous = BoardedV1, test = false)]
    struct Boarded {
        gate: String,
        row: u32,
    }

    impl Step<BoardedV1> for Boarded {
        fn step(v1: BoardedV1, _: &Stored<'_>) -> Self {
            Self { gate: v1.gate, row: 1 }
        }
    }

    /// Events through the derive: `boarded` in two versions, so that the build knows both formats.
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Events)]
    enum FlightEvent {
        Boarded(Boarded),
    }

    /// An aggregate type whose events list their formats.
    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    struct Flight;

    impl Aggregate for Flight {
        const TYPE: &'static str = "flight";
        type Id = String;
        type Command = Book;
        type Event = FlightEvent;
        type Rejection = SeatTaken;
        type Rules = ();

        fn apply(&mut self, _: FlightEvent) {}
    }

    impl Decide<Flight> for Book {
        fn decide(self, _: &Flight, _: &()) -> Result<FlightEvent, SeatTaken> {
            Ok(FlightEvent::Boarded(Boarded { gate: self.seat, row: 1 }))
        }
    }

    impl Reactions for Flight {
        fn react(_: &Decided<'_, Self>, _: &mut Then) {}
    }

    /// A second aggregate type over the same events, with a journal of its own.
    #[derive(Clone, Debug, Default, Serialize, Deserialize)]
    struct Hangar;

    impl Aggregate for Hangar {
        const TYPE: &'static str = "hangar";
        type Id = String;
        type Command = Book;
        type Event = FlightEvent;
        type Rejection = SeatTaken;
        type Rules = ();

        fn apply(&mut self, _: FlightEvent) {}
    }

    impl Decide<Hangar> for Book {
        fn decide(self, _: &Hangar, _: &()) -> Result<FlightEvent, SeatTaken> {
            Ok(FlightEvent::Boarded(Boarded { gate: self.seat, row: 1 }))
        }
    }

    impl Reactions for Hangar {
        fn react(_: &Decided<'_, Self>, _: &mut Then) {}
    }

    /// Two views over a flight.
    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Gates;

    impl View<Flight> for Gates {
        const NAME: &'static str = "gates";

        fn apply(&mut self, _: &EventEnvelope<Flight>) {}
    }

    #[derive(Debug, Default, PartialEq, Serialize, Deserialize)]
    struct Rows;

    impl View<Flight> for Rows {
        const NAME: &'static str = "rows";

        fn apply(&mut self, _: &EventEnvelope<Flight>) {}
    }

    /// A journal in memory with one aggregate of type `A` whose events are stored as `formats`, in this order.
    async fn journal_with<A: Aggregate>(formats: &[(&str, i32)]) -> MemoryEventRepository {
        let samples: Vec<(&str, i32, &str)> = formats
            .iter()
            .map(|(event_type, version)| (*event_type, *version, "{}"))
            .collect();
        let journal = MemoryEventRepository::default();
        journal
            .persist::<A>(&stored_history::<A>("a-1", &samples), None)
            .await
            .unwrap();
        journal
    }

    fn stored(event_type: &str, event_version: i32) -> StoredFormat {
        StoredFormat {
            event_type: event_type.into(),
            event_version,
        }
    }

    /// The log lines of `check_stored_formats` over `journal`, and its answer.
    async fn logged(journal: MemoryEventRepository, checkers: &[JournalChecker]) -> (Result<(), BuildError>, String) {
        let warm_up = || {
            for listed in [true, false] {
                log_stored_formats(&FormatCheck {
                    aggregate_type: "prime",
                    listed,
                    stored: Vec::new(),
                    unreadable: Vec::new(),
                });
            }
        };
        let mut source = FormatSource::Memory(&journal);
        cqrsx_fixtures::logs::capture_at(tracing::Level::INFO, warm_up, check_stored_formats(&mut source, checkers)).await
    }

    fn names(checkers: &[JournalChecker]) -> Vec<&'static str> {
        checkers.iter().map(|checker| checker.aggregate_type).collect()
    }

    #[tokio::test]
    async fn a_journal_the_build_reads_passes_and_is_logged_with_its_stored_formats() {
        let journal = journal_with::<Flight>(&[("boarded", 1), ("boarded", 2), ("boarded", 2)]).await;
        journal
            .persist::<Wallet>(&stored_history::<Wallet>("w-1", &[("recorded", 1, "{}")]), None)
            .await
            .unwrap();
        let checkers = [
            JournalChecker::of::<Flight>(),
            JournalChecker::of::<Hangar>(),
            JournalChecker::of::<Wallet>(),
        ];
        let (checked, log) = logged(journal, &checkers).await;
        checked.unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 3, "one line per type: {log}");
        assert!(
            lines[0].contains(r#"aggregate_type="flight""#) && lines[0].contains("stored_formats=2"),
            "{log}"
        );
        assert!(
            lines[0].contains("the build reads every stored format of the journal"),
            "{log}"
        );
        assert!(lines[0].contains(r#"operation="check_formats""#) && lines[0].contains(r#"component="framework""#));
        assert!(
            lines[1].contains(r#"aggregate_type="hangar""#) && lines[1].contains("stored_formats=0"),
            "a type without events: {log}"
        );
        assert!(
            lines[2].contains(r#"aggregate_type="wallet""#)
                && lines[2].contains("stored_formats=1")
                && lines[2].contains("list no formats: the stored formats of its journal are not checked"),
            "a type that lists no formats: {log}"
        );
        assert!(
            !log.contains("boarded") && !log.contains("recorded"),
            "no event type in the log: {log}"
        );
    }

    #[tokio::test]
    async fn an_unreadable_format_refuses_the_build_and_names_the_type_and_every_format() {
        let journal = journal_with::<Flight>(&[("boarded", 1), ("boarded", 3), ("ghost", 1)]).await;
        let checkers = [JournalChecker::of::<Hangar>(), JournalChecker::of::<Flight>()];
        let (checked, log) = logged(journal, &checkers).await;
        let refused = checked.unwrap_err();
        assert!(
            matches!(
                &refused,
                BuildError::UnreadableFormats { aggregate_type: "flight", formats }
                    if *formats == [stored("boarded", 3), stored("ghost", 1)]
            ),
            "{refused:?}"
        );
        assert_eq!(refused.cause(), FailureCause::Defect);
        assert_eq!(
            refused.to_string(),
            "the journal of `flight` holds formats this build does not read: boarded v3, ghost v1"
        );
        assert!(
            log.contains(r#"aggregate_type="hangar""#),
            "the type before it was checked: {log}"
        );
        assert!(!log.contains("flight"), "the type that is refused has no line: {log}");
    }

    #[tokio::test]
    async fn a_type_only_a_view_names_is_checked_and_a_type_nobody_names_is_not() {
        let view_only = |_: &Setup| -> Result<Module, SetupError> { Ok(Module::new("gates").view::<Gates, Flight>()) };
        let assembly = Cqrsx::with_settings(Settings::default())
            .module(view_only)
            .assemble()
            .unwrap();
        let checkers = named_journals(&assembly.aggregates, &assembly.views);
        assert_eq!(names(&checkers), ["flight"]);
        // The journal of the view's type refuses the build; unreadable formats of a type nobody names do not.
        let journal = journal_with::<Flight>(&[("boarded", 9)]).await;
        let (checked, _) = logged(journal, &checkers).await;
        assert!(matches!(
            checked,
            Err(BuildError::UnreadableFormats {
                aggregate_type: "flight",
                ..
            })
        ));
        let journal = journal_with::<Hangar>(&[("boarded", 9)]).await;
        let (checked, log) = logged(journal, &checkers).await;
        checked.unwrap();
        assert!(log.contains("flight") && !log.contains("hangar"), "{log}");
    }

    #[tokio::test]
    async fn a_type_named_by_an_aggregate_and_a_view_is_checked_once() {
        let named_often = |_: &Setup| -> Result<Module, SetupError> {
            Ok(Module::new("flights")
                .view::<Rows, Flight>()
                .aggregate::<Flight>(())
                .aggregate::<Show>(())
                .view::<Gates, Flight>())
        };
        let assembly = Cqrsx::with_settings(Settings::default())
            .module(named_often)
            .assemble()
            .unwrap();
        let checkers = named_journals(&assembly.aggregates, &assembly.views);
        assert_eq!(
            names(&checkers),
            ["flight", "show"],
            "the aggregates in the order of registration, each type once"
        );
        let journal = journal_with::<Flight>(&[("boarded", 1)]).await;
        let (checked, log) = logged(journal, &checkers).await;
        checked.unwrap();
        assert_eq!(log.matches(r#"aggregate_type="flight""#).count(), 1, "{log}");
    }

    #[tokio::test]
    async fn a_name_from_the_journal_reaches_the_text_only_as_a_plain_identifier() {
        let evil = " \nforged line";
        let journal = journal_with::<Flight>(&[(evil, 1)]).await;
        let (checked, log) = logged(journal, &[JournalChecker::of::<Flight>()]).await;
        let refused = checked.unwrap_err();
        assert_eq!(
            refused.to_string(),
            "the journal of `flight` holds formats this build does not read: unknown v1"
        );
        assert!(
            matches!(&refused, BuildError::UnreadableFormats { formats, .. } if formats[0].event_type == evil),
            "the variant keeps the name as it is: {refused:?}"
        );
        assert!(!log.contains("forged"), "{log}");
    }

    /// A build in memory checks its journals, which are empty, and passes; the check needs no feature of its own.
    #[tokio::test]
    async fn a_memory_build_checks_its_empty_journals_and_passes() {
        let flights = |_: &Setup| -> Result<Module, SetupError> {
            Ok(Module::new("flights").aggregate::<Flight>(()).view::<Gates, Flight>())
        };
        Cqrsx::with_settings(Settings::default())
            .event_store(InMemory)
            .projections(InMemory)
            .module(crate::test_support::shows)
            .module(crate::test_support::wallets)
            .module(flights)
            .build()
            .await
            .unwrap();
        assert_eq!(FlightEvent::FORMATS.len(), 2);
    }

    /// A queue in memory, and the tasks of the formats it is given: each written by a journal of its own, then left
    /// pending, claimed (in work) or claimed and failed, as the state says.
    struct Tasks {
        journal: MemoryEventRepository,
        queue: MemoryTaskQueue,
        written: usize,
    }

    #[derive(Clone, Copy)]
    enum State {
        Pending,
        InWork,
        /// Failed as a task its handler cannot read: the check counts it.
        Failed,
        /// Failed by the handler's answer: the check does not count it.
        Refused,
        Completed,
    }

    impl Tasks {
        fn new() -> Self {
            let journal = MemoryEventRepository::default();
            Self {
                queue: MemoryTaskQueue::new(journal.clone()),
                journal,
                written: 0,
            }
        }

        async fn put(&mut self, task_type: &str, version: i32, state: State) {
            use cqrsx_core::{
                task::NewTask,
                worker::queue::{TaskQueue, settlement::SettlementRequest},
            };
            self.written += 1;
            let format = TaskFormat::try_new(task_type, version).unwrap();
            let task = NewTask::from_payload(format.clone(), serde_json::json!({})).unwrap();
            let events = stored_history::<Flight>(&format!("f-{}", self.written), &[("boarded", 1, "{}")]);
            self.journal
                .persist_with_tasks::<Flight>(&events, None, &[task])
                .await
                .unwrap();
            if matches!(state, State::Pending) {
                return;
            }
            let claimed = self.queue.claim(&format, "w", 1, Duration::from_secs(60)).await.unwrap();
            let request = match state {
                State::Failed => SettlementRequest::Unreadable { reason: "no".into() },
                State::Refused => SettlementRequest::Failed { reason: "no".into() },
                State::Completed => SettlementRequest::Completed,
                State::Pending | State::InWork => return,
            };
            self.queue.settle(&claimed[0], request).await.unwrap();
        }
    }

    fn handled(formats: &[(&str, i32)]) -> Vec<TaskFormat> {
        formats
            .iter()
            .map(|(task_type, version)| TaskFormat::try_new(*task_type, *version).unwrap())
            .collect()
    }

    const WINDOW: Duration = Duration::from_secs(3 * 86_400);

    /// The log lines of `check_stored_task_formats` over `tasks` at `info`, and its answer.
    async fn task_logged(tasks: &Tasks, handled: &[TaskFormat]) -> (Result<(), BuildError>, String) {
        let warm_up = || {
            let check = |other_types| TaskFormatCheck {
                stored: Vec::new(),
                without_handler: Vec::new(),
                other_types,
            };
            log_stored_task_formats(&check(Vec::new()));
            log_stored_task_formats(&check(vec![StoredTaskFormat {
                format: TaskFormat::try_new("prime", 1).unwrap(),
                status: StoredTaskStatus::Pending,
            }]));
        };
        let mut source = TaskFormatSource::Memory(&tasks.queue);
        cqrsx_fixtures::logs::capture_at(
            tracing::Level::INFO,
            warm_up,
            check_stored_task_formats(&mut source, handled, WINDOW),
        )
        .await
    }

    #[tokio::test(start_paused = true)]
    async fn every_stored_format_with_a_handler_passes_with_one_info_line_and_a_handler_without_tasks_is_no_error() {
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 1, State::Pending).await;
        tasks.put("mail_ticket", 1, State::InWork).await;
        tasks.put("mail_ticket", 1, State::Failed).await;
        let handlers = handled(&[("record_ticket", 1), ("mail_ticket", 1), ("audit", 1)]);
        let (checked, log) = task_logged(&tasks, &handlers).await;
        checked.unwrap();
        assert_eq!(log.lines().count(), 1, "{log}");
        assert!(
            log.contains("INFO") && log.contains("stored_formats=2") && log.contains(r#"operation="check_task_formats""#),
            "a format in work and failed is one format: {log}"
        );
        assert!(
            log.contains("the build has a handler for every stored version of its task types")
                && log.contains(r#"component="framework""#),
            "{log}"
        );
        assert!(!log.contains("WARN"), "{log}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_version_of_a_handled_type_without_a_handler_refuses_the_build_in_every_state_that_may_still_run() {
        for state in [State::Pending, State::InWork, State::Failed] {
            let mut tasks = Tasks::new();
            tasks.put("record_ticket", 1, State::Pending).await;
            tasks.put("record_ticket", 2, state).await;
            let before = tasks.queue.tasks();
            let (checked, log) = task_logged(&tasks, &handled(&[("record_ticket", 1)])).await;
            let refused = checked.unwrap_err();
            let states = match state {
                State::Pending => "pending",
                State::InWork => "processing",
                State::Failed | State::Refused | State::Completed => "failed",
            };
            assert_eq!(
                refused.to_string(),
                format!("the queue holds tasks of formats this build has no handler for: record_ticket v2 ({states})")
            );
            assert!(matches!(&refused, BuildError::TasksWithoutHandler { formats } if formats.len() == 1));
            assert_eq!(refused.cause(), FailureCause::Defect);
            assert_eq!(refused.cause().exit_code(), std::process::ExitCode::from(70));
            assert!(log.is_empty(), "a refusal logs nothing itself: {log}");
            assert_eq!(tasks.queue.tasks(), before, "the check changes no task");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_tasks_the_build_does_not_run_stay_as_they_were_and_a_build_with_the_handler_takes_them() {
        use cqrsx_core::worker::queue::TaskQueue;
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 2, State::Pending).await;
        let (checked, _) = task_logged(&tasks, &handled(&[("record_ticket", 1)])).await;
        checked.unwrap_err();
        assert!(
            tasks
                .queue
                .claim(
                    &TaskFormat::try_new("record_ticket", 1).unwrap(),
                    "w",
                    1,
                    Duration::from_secs(60)
                )
                .await
                .unwrap()
                .is_empty(),
            "the build with only version 1 takes none"
        );
        let (checked, _) = task_logged(&tasks, &handled(&[("record_ticket", 1), ("record_ticket", 2)])).await;
        checked.unwrap();
        let format = TaskFormat::try_new("record_ticket", 2).unwrap();
        assert_eq!(
            tasks
                .queue
                .claim(&format, "w", 1, Duration::from_secs(60))
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_failure_outside_the_window_and_a_completed_task_do_not_refuse_the_build() {
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 2, State::Failed).await;
        tasks.put("record_ticket", 3, State::Completed).await;
        let handlers = handled(&[("record_ticket", 1)]);
        let (checked, _) = task_logged(&tasks, &handlers).await;
        checked.unwrap_err();
        tokio::time::advance(WINDOW + Duration::from_secs(1)).await;
        let (checked, log) = task_logged(&tasks, &handlers).await;
        checked.unwrap();
        assert!(log.contains("stored_formats=0"), "{log}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_its_handler_refused_does_not_refuse_the_build_but_one_that_failed_otherwise_does() {
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 2, State::Refused).await;
        let handlers = handled(&[("record_ticket", 1)]);
        let (checked, log) = task_logged(&tasks, &handlers).await;
        checked.unwrap();
        assert!(log.contains("stored_formats=0"), "{log}");
        tasks.put("record_ticket", 2, State::Failed).await;
        let (checked, _) = task_logged(&tasks, &handlers).await;
        assert_eq!(
            checked.unwrap_err().to_string(),
            "the queue holds tasks of formats this build has no handler for: record_ticket v2 (failed)"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn every_format_without_a_handler_is_named_once_with_its_states_in_the_order_of_type_and_version() {
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 3, State::InWork).await;
        tasks.put("record_ticket", 2, State::Failed).await;
        tasks.put("record_ticket", 2, State::Pending).await;
        tasks.put("mail_ticket", 7, State::Pending).await;
        tasks.put("mail_ticket", 1, State::Pending).await;
        let handlers = handled(&[("record_ticket", 1), ("mail_ticket", 1)]);
        let (checked, _) = task_logged(&tasks, &handlers).await;
        assert_eq!(
            checked.unwrap_err().to_string(),
            "the queue holds tasks of formats this build has no handler for: mail_ticket v7 (pending), \
             record_ticket v2 (pending, failed), record_ticket v3 (processing)"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_build_without_handlers_does_not_ask_the_queue() {
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 1, State::Pending).await;
        tasks.put("mail_ticket", 1, State::Failed).await;
        let (checked, log) = task_logged(&tasks, &[]).await;
        checked.unwrap();
        assert!(log.is_empty(), "no line: the queue was not asked: {log}");
        // The same queue, asked with an impossible window, would fail: the build with no handler never asks.
        let mut source = TaskFormatSource::Memory(&tasks.queue);
        check_stored_task_formats(&mut source, &[], Duration::MAX).await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_type_the_build_has_no_handler_for_is_another_process_and_one_warning_names_its_formats() {
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 1, State::Pending).await;
        tasks.put("audit", 1, State::Pending).await;
        tasks.put("audit", 1, State::InWork).await;
        tasks.put("billing", 4, State::Failed).await;
        let (checked, log) = task_logged(&tasks, &handled(&[("record_ticket", 1)])).await;
        checked.unwrap();
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(lines.len(), 2, "{log}");
        assert!(lines[0].contains("INFO") && lines[0].contains("stored_formats=3"), "{log}");
        assert!(
            lines[1].contains("WARN")
                && lines[1].contains(r#"formats="audit v1 (pending, processing), billing v4 (failed)""#)
                && lines[1].contains("the queue holds tasks of types this build has no handler for")
                && lines[1].contains(r#"operation="check_task_formats""#),
            "{log}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_names_the_versions_of_the_types_the_build_handles_and_not_the_other_types() {
        let mut tasks = Tasks::new();
        tasks.put("record_ticket", 2, State::Pending).await;
        tasks.put("audit", 1, State::Pending).await;
        let (checked, _) = task_logged(&tasks, &handled(&[("record_ticket", 1)])).await;
        let refused = checked.unwrap_err();
        assert_eq!(
            refused.to_string(),
            "the queue holds tasks of formats this build has no handler for: record_ticket v2 (pending)"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_task_type_from_the_queue_reaches_the_text_and_the_log_only_as_a_plain_identifier() {
        let mut tasks = Tasks::new();
        let evil = "secret\nforged line \"quoted\"";
        tasks.put(evil, 1, State::Pending).await;
        tasks.put("record_ticket", 2, State::Pending).await;
        let (checked, log) = task_logged(&tasks, &handled(&[("record_ticket", 1)])).await;
        let refused = checked.unwrap_err();
        assert_eq!(
            refused.to_string(),
            "the queue holds tasks of formats this build has no handler for: record_ticket v2 (pending)"
        );
        assert!(log.is_empty());
        // Another process's task type with the same name: the warning prints it as `unknown`.
        let mut tasks = Tasks::new();
        tasks.put(evil, 1, State::Pending).await;
        let (checked, log) = task_logged(&tasks, &handled(&[("record_ticket", 1)])).await;
        checked.unwrap();
        assert!(log.contains(r#"formats="unknown v1 (pending)""#), "{log}");
        assert!(!log.contains("secret") && !log.contains("forged"), "{log}");
        // The same name as a version of the build's own type cannot be: a name that is no identifier has no handler.
        let shown = BuildError::TasksWithoutHandler {
            formats: vec![StoredTaskFormat {
                format: TaskFormat::try_new(evil, 3).unwrap(),
                status: StoredTaskStatus::Failed,
            }],
        };
        assert_eq!(
            shown.to_string(),
            "the queue holds tasks of formats this build has no handler for: unknown v3 (failed)"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_queue_that_does_not_answer_fails_the_build_as_a_failure_of_the_moment() {
        let tasks = Tasks::new();
        let mut source = TaskFormatSource::Memory(&tasks.queue);
        let failed = check_stored_task_formats(&mut source, &handled(&[("record_ticket", 1)]), Duration::MAX)
            .await
            .unwrap_err();
        assert!(matches!(&failed, BuildError::StoredTaskFormats { .. }), "{failed:?}");
        assert_eq!(failed.cause(), FailureCause::Runtime);
        assert_eq!(failed.cause().exit_code(), std::process::ExitCode::from(75));
        assert!(
            failed
                .to_string()
                .starts_with("the formats of the tasks in the queue could not be read: "),
            "{failed}"
        );
    }
}

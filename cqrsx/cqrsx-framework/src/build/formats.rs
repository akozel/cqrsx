//! The check of the stored formats when a framework is built: the journal of every aggregate type the modules name is
//! asked which formats it holds, and a format the events of the type do not list refuses the build.
use super::BuildError;
#[cfg(feature = "operation-utils")]
use crate::Cqrsx;
#[cfg(feature = "event-store-postgres")]
use crate::postgres::event_repository::PostgresEventRepository;
use crate::{diagnostics::log_stored_formats, views::PersistenceFuture};
#[cfg(feature = "operation-utils")]
use cqrsx_core::journal::check::JournalCheck;
use cqrsx_core::{
    domain::aggregate::Aggregate,
    journal::{PersistenceError, check::FormatCheck},
};
#[cfg(feature = "test-utils")]
use cqrsx_core::{journal::check::check_formats, memory::event_repository::MemoryEventRepository};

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
/// that the build checks the stored formats of every type once (and, with `operation-utils`, `Cqrsx::check_journals`
/// reads every type once).
#[derive(Clone, Copy)]
pub(crate) struct JournalChecker {
    pub(crate) aggregate_type: &'static str,
    formats: for<'a, 's> fn(&'a mut FormatSource<'s>) -> PersistenceFuture<'a, FormatCheck>,
    #[cfg(feature = "operation-utils")]
    pub(crate) check: for<'a> fn(&'a Cqrsx) -> PersistenceFuture<'a, JournalCheck>,
}

impl JournalChecker {
    /// The journal of `A`.
    pub(crate) fn of<A: Aggregate + 'static>() -> Self {
        Self {
            aggregate_type: A::TYPE,
            formats: |source| Box::pin(source.check_formats::<A>()),
            #[cfg(feature = "operation-utils")]
            check: |cqrsx| Box::pin(cqrsx.check_journal::<A>()),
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
        memory::event_repository::MemoryEventRepository,
        reactions::{Decided, Reactions, Then},
        testing::stored::stored_history,
        view::View,
    };
    use serde::{Deserialize, Serialize};

    #[derive(Debug, Clone, PartialEq, Deserialize)]
    #[event(name = "boarded", version = 1)]
    struct BoardedV1 {
        gate: String,
    }

    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    #[event(name = "boarded", version = 2, previous = BoardedV1)]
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
}

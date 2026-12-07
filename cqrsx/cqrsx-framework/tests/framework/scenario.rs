//! The path of `tests/in_memory/planning.rs` through modules on the framework in memory: a box office whose bookings go into
//! the fans' wallets by a step of a chain, whose recorded tickets are mailed through a dependency, with a view of the
//! halls; the commands, the tasks, the view and the chain's causation, written with the macros.
use crate::modules::*;
#[cfg(feature = "operation-utils")]
use cqrsx_core::journal::check::{FormatCount, LongestHistory, UnreadableEvent};
use cqrsx_core::{
    command::{CommandError, causation::CORRELATION_ID},
    domain::aggregate::Aggregate,
    domain::command::CommandId,
    journal::{repository::EventRepository, serialized_event::SerializedEvent, snapshot::SerializedSnapshot},
    memory::task_queue::TaskStatus,
    testing::stored::{assert_every_format_has_a_sample, assert_state_sample, stored_history},
};
#[cfg(feature = "operation-utils")]
use cqrsx_framework::views::ViewsError;
use cqrsx_framework::{Cqrsx, memory::InMemory};
#[cfg(feature = "operation-utils")]
use cqrsx_framework::{
    module::Module,
    setup::{Setup, SetupError},
};
use serde_json::json;
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

#[tokio::test]
async fn the_box_office_and_the_wallets_run_through_their_modules_in_memory() {
    let outbox = Arc::new(Outbox::default());
    let mail: Arc<Mailer> = outbox.clone();
    let cqrsx = Cqrsx::from_lookup("SHOP", |name| (name == "SHOP_ATTEMPTS").then(|| "5".to_owned()))
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .provide(mail)
        .build()
        .await
        .unwrap();
    let booking_id = Uuid::now_v7();
    let book = |fan: &str, booking_id| BookSeat {
        seat: "A1".into(),
        fan: fan.into(),
        booking_id,
    };
    let booked = cqrsx
        .execute::<Show>(&"s-1".into(), booking_id.into(), book("fox", booking_id))
        .await
        .unwrap();
    assert_eq!(
        booked.tasks[0].max_attempts().get(),
        5,
        "the policy's budget from SHOP_ATTEMPTS"
    );
    assert_eq!(
        cqrsx
            .execute::<Show>(&"s-1".into(), CommandId::generate(), book("panda", Uuid::now_v7()))
            .await
            .unwrap_err(),
        CommandError::Rejected(ShowError::SeatTaken { seat: "A1".into() })
    );

    assert_eq!(
        cqrsx.run_tasks().await.unwrap(),
        2,
        "the step, then the e-mail its command published"
    );
    assert_eq!(*outbox.0.lock().unwrap(), ["fox:A1"]);
    let tasks = cqrsx.outbox().unwrap().tasks();
    let delivered: Vec<(&str, TaskStatus)> = tasks
        .iter()
        .map(|task| (task.entry.task.format().task_type(), task.status))
        .collect();
    assert_eq!(
        delivered,
        [
            ("record_ticket", TaskStatus::Completed),
            ("mail_ticket", TaskStatus::Completed)
        ]
    );
    let chain = booking_id.to_string();
    assert_eq!(
        tasks[1].entry.task.metadata()[CORRELATION_ID],
        chain,
        "one correlation id along the chain"
    );
    assert_eq!(
        (&tasks[1].entry.task.metadata()["template"], tasks[1].entry.task.payload()),
        (&json!("ticket"), &json!({ "to": "fox", "seat": "A1" })),
        "the metadata of the application is kept next to the body of the task"
    );
    let recorded = cqrsx.journal().unwrap().events::<Wallet>("fox").await.unwrap();
    assert_eq!(recorded[0].correlation_id, CommandId::from(booking_id));
    assert_ne!(
        recorded[0].command_id, recorded[0].correlation_id,
        "the step is a command of its own"
    );

    cqrsx.catch_up().await.unwrap();
    let hall = cqrsx.view::<Hall>().get(&"s-1").await.unwrap().unwrap();
    assert_eq!(hall.view.seats, BTreeMap::from([("A1".to_owned(), "fox".to_owned())]));
    #[cfg(feature = "operation-utils")]
    assert_eq!(cqrsx.views().verify("halls").await.unwrap().differences, []);
}

#[tokio::test]
async fn the_chain_of_a_booking_is_read_back_from_its_mail_to_its_first_command_by_two_ids_in_memory() {
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
        .await
        .unwrap();
    let booking_id = Uuid::now_v7();
    let book = BookSeat {
        seat: "A1".into(),
        fan: "fox".into(),
        booking_id,
    };
    cqrsx.execute::<Show>(&"s-1".into(), booking_id.into(), book).await.unwrap();
    assert_eq!(cqrsx.run_tasks().await.unwrap(), 2);

    let tasks: Vec<TaskRow> = cqrsx
        .outbox()
        .unwrap()
        .tasks()
        .into_iter()
        .map(|task| TaskRow {
            task_type: task.entry.task.format().task_type().to_owned(),
            id: task.entry.task.id(),
            payload: task.entry.task.payload().clone(),
            metadata: task.entry.task.metadata().clone(),
        })
        .collect();
    let journal = cqrsx.journal().unwrap();
    let mut events = Vec::new();
    for (aggregate_type, id) in [(Show::TYPE, "s-1"), (Wallet::TYPE, "fox")] {
        let stored = match aggregate_type {
            Show::TYPE => journal.events::<Show>(id).await.unwrap(),
            _ => journal.events::<Wallet>(id).await.unwrap(),
        };
        events.extend(stored.into_iter().map(|event| EventRow {
            aggregate_type: aggregate_type.to_owned(),
            command_id: event.command_id.into(),
            correlation_id: event.correlation_id.into(),
        }));
    }
    assert_eq!(walk_the_chain_from_the_mail_to_the_booking(&tasks, &events), booking_id);
}

#[cfg(feature = "operation-utils")]
#[tokio::test]
async fn a_uuid_field_of_a_command_is_data_and_never_its_id() {
    let outbox = Arc::new(Outbox::default());
    let mail: Arc<Mailer> = outbox.clone();
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .provide(mail)
        .build()
        .await
        .unwrap();
    let (field, given) = (Uuid::now_v7(), CommandId::generate());
    let book = |seat: &str| BookSeat {
        seat: seat.into(),
        fan: "fox".into(),
        booking_id: field,
    };
    cqrsx
        .execute::<Show>(&"s-1".into(), CommandId::generate(), book("A1"))
        .await
        .unwrap();
    cqrsx.execute::<Show>(&"s-1".into(), given, book("A2")).await.unwrap();
    let events = cqrsx.history::<Show>(&"s-1".into()).await.unwrap();
    for event in &events {
        let ShowEvent::SeatBooked(booked) = &event.payload;
        assert_eq!(booked.booking_id, field, "the field reaches the event as data");
    }
    assert_ne!(
        Uuid::from(events[0].command_id),
        field,
        "the id of a command is the one given"
    );
    assert_eq!(
        (events[1].command_id, events[1].correlation_id),
        (given, given),
        "the id of a command is its argument"
    );
}

#[tokio::test]
async fn a_repeated_command_id_leaves_the_halls_and_their_checkpoint_as_they_were_in_memory() {
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
        .await
        .unwrap();
    repeat_a_booking_and_find_the_halls_unchanged(&cqrsx).await;
}

#[tokio::test]
async fn a_repeat_older_than_the_snapshot_leaves_the_halls_their_checkpoint_and_the_outbox_as_they_were_in_memory() {
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
        .await
        .unwrap();
    repeat_a_booking_older_than_the_snapshot_and_find_the_halls_and_the_outbox_unchanged(&cqrsx, async || {
        cqrsx.outbox().unwrap().tasks().len()
    })
    .await;
}

/// The id of the booking that version 1 of the event stored.
pub(crate) const OLDER_BOOKING_ID: Uuid = Uuid::from_u128(0x0190_0000_0000_7000_8000_0000_0000_0001);

/// The first event of `show` as the first version of the box office stored it: seat A1 booked by fox, the fan under
/// `holder`.
pub(crate) fn older_booking(show: &str) -> SerializedEvent {
    let command_id = CommandId::from(OLDER_BOOKING_ID);
    SerializedEvent {
        aggregate_id: show.to_owned(),
        sequence: 1,
        aggregate_type: Show::TYPE.to_owned(),
        event_type: "seat_booked".to_owned(),
        event_version: 1,
        command_id,
        correlation_id: command_id,
        recorded_at: std::time::SystemTime::now().into(),
        payload: format!(r#"{{"seat":"A1","holder":"fox","booking_id":"{OLDER_BOOKING_ID}"}}"#),
        metadata: "{}".to_owned(),
    }
}

/// A booking stored by the first version of the event, written to the journal of `show` as its sequence 1 before the call,
/// is read as the current one by everything that reads the journal: the command that decides on it, the view of the halls
/// and, with `operation-utils`, the history, the verification of the view and the rebuild of its document.
pub(crate) async fn a_booking_of_an_older_version_is_read_as_the_current_one(cqrsx: &Cqrsx, show: &str) {
    let book = |seat: &str| BookSeat {
        seat: seat.into(),
        fan: "panda".into(),
        booking_id: Uuid::now_v7(),
    };
    assert_eq!(
        cqrsx
            .execute::<Show>(&show.to_owned(), CommandId::generate(), book("A1"))
            .await
            .unwrap_err(),
        CommandError::Rejected(ShowError::SeatTaken { seat: "A1".into() }),
        "the command decides on the older booking read as the current one"
    );
    let booked = cqrsx
        .execute::<Show>(&show.to_owned(), CommandId::generate(), book("A2"))
        .await
        .unwrap();
    assert_eq!(booked.events[0].sequence, 2);

    cqrsx.catch_up().await.unwrap();
    let seats = BTreeMap::from([("A1".to_owned(), "fox".to_owned()), ("A2".to_owned(), "panda".to_owned())]);
    let hall = cqrsx.view::<Hall>().get(&show).await.unwrap().unwrap();
    assert_eq!(hall.view.seats, seats);
    #[cfg(feature = "operation-utils")]
    {
        let history = cqrsx.history::<Show>(&show.to_owned()).await.unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(
            history[0].payload,
            ShowEvent::SeatBooked(SeatBooked {
                seat: "A1".into(),
                fan: "fox".into(),
                booking_id: OLDER_BOOKING_ID,
            })
        );
        assert_eq!(cqrsx.views().verify("halls").await.unwrap().differences, []);

        // The rebuild reads the same history through the same chain: the document is replaced, and is the same.
        loop {
            match cqrsx.view::<Hall>().rebuild(&show).await {
                Ok(()) => break,
                Err(ViewsError::NotStarted) => tokio::time::sleep(std::time::Duration::from_millis(5)).await,
                Err(error) => panic!("the rebuild is refused: {error}"),
            }
        }
        let rebuilt = tokio::time::timeout(std::time::Duration::from_secs(30), async {
            loop {
                let again = cqrsx.view::<Hall>().get(&show).await.unwrap().unwrap();
                if again.revision > hall.revision {
                    break again;
                }
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the document of the show is rebuilt");
        assert_eq!(rebuilt.view.seats, seats);
        assert_eq!(cqrsx.views().verify("halls").await.unwrap().differences, []);
    }
}

#[tokio::test]
async fn a_booking_of_an_older_version_is_read_as_the_current_one_in_memory() {
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
        .await
        .unwrap();
    cqrsx
        .journal()
        .unwrap()
        .persist::<Show>(&[older_booking("s-old")], None)
        .await
        .unwrap();
    a_booking_of_an_older_version_is_read_as_the_current_one(&cqrsx, "s-old").await;
}

/// The build checks the journal of `Show` as it stands: an event of the first version, which the chain reads, one of the
/// current version, and one of a format newer than the code, which it does not.
#[cfg(feature = "operation-utils")]
#[tokio::test]
async fn the_build_checks_the_journal_of_an_aggregate_type_in_memory() {
    let cqrsx = Cqrsx::from_lookup("SHOP", |_| None)
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
        .await
        .unwrap();
    let empty = cqrsx.check_journal::<Show>().await.unwrap();
    assert_eq!((empty.events, empty.longest), (0, None));
    let later = |sequence, event_version, payload: &str| {
        let command_id = CommandId::generate();
        SerializedEvent {
            sequence,
            event_version,
            command_id,
            correlation_id: command_id,
            payload: payload.to_owned(),
            ..older_booking("s-check")
        }
    };
    let current = format!(r#"{{"seat":"A2","fan":"panda","booking_id":"{}"}}"#, Uuid::now_v7());
    cqrsx
        .journal()
        .unwrap()
        .persist::<Show>(&[older_booking("s-check"), later(2, 2, &current), later(3, 3, "{}")], None)
        .await
        .unwrap();
    let check = cqrsx.check_journal::<Show>().await.unwrap();
    let count = |event_version| FormatCount {
        event_type: "seat_booked".into(),
        event_version,
        events: 1,
    };
    assert_eq!((check.aggregate_type, check.events, check.unreadable), ("show", 3, 1));
    assert_eq!(check.formats, [count(1), count(2), count(3)]);
    assert_eq!(
        check.first_unreadable,
        [UnreadableEvent {
            aggregate_id: "s-check".into(),
            sequence: 3,
            event_type: "seat_booked".into(),
            event_version: 3,
            kind: "unknown_format",
        }]
    );
    assert_eq!(
        check.longest,
        Some(LongestHistory {
            aggregate_id: "s-check".into(),
            events: 3
        })
    );
    assert!(!check.is_readable());
}

/// The module of a view of the shows and nothing else: the type `Show` is named by the view alone.
#[cfg(feature = "operation-utils")]
fn halls_alone(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("halls_alone").view::<Hall, Show>())
}

/// `check_journals` names every aggregate type once: the aggregates in the order of their registration, then the type
/// that only a view names; a type named by an aggregate and by a view is one report.
#[cfg(feature = "operation-utils")]
#[tokio::test]
async fn the_build_checks_the_journals_of_every_aggregate_type_it_names() {
    let build = async |first: fn(&Setup) -> Result<Module, SetupError>, second: fn(&Setup) -> Result<Module, SetupError>| {
        Cqrsx::from_lookup("SHOP", |_| None)
            .event_store(InMemory)
            .projections(InMemory)
            .module(first)
            .module(second)
            .build()
            .await
            .unwrap()
    };
    let types = async |cqrsx: &Cqrsx| {
        let checks = cqrsx.check_journals().await.unwrap();
        checks
            .iter()
            .map(|check| (check.aggregate_type, check.events))
            .collect::<Vec<_>>()
    };
    let cqrsx = build(box_office, wallets).await;
    cqrsx
        .journal()
        .unwrap()
        .persist::<Show>(&[older_booking("s-all")], None)
        .await
        .unwrap();
    assert_eq!(
        types(&cqrsx).await,
        [(Show::TYPE, 1), (Wallet::TYPE, 0)],
        "the show is named by its aggregate and its view, and checked once"
    );
    let cqrsx = build(wallets, halls_alone).await;
    assert_eq!(
        types(&cqrsx).await,
        [(Wallet::TYPE, 0), (Show::TYPE, 0)],
        "the show is named by its view alone"
    );
}

/// A snapshot written by another release (its first half is `v1`, the code's is `v1;seat_booked.2`) is not used, though
/// its state would free the seat: the history is read through the chain and the seat is taken. The first commit after
/// the load writes a snapshot of the code's format at once, with the interval far off.
#[tokio::test]
async fn a_snapshot_of_another_format_is_not_used_and_the_first_commit_replaces_it_in_memory() {
    let cqrsx = Cqrsx::from_lookup("SHOP", |name| (name == "SHOP_SNAPSHOT_EVERY").then(|| "100".to_owned()))
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
        .await
        .unwrap();
    let show = "s-other-format".to_owned();
    cqrsx
        .journal()
        .unwrap()
        .persist::<Show>(
            &[older_booking(&show)],
            Some(SerializedSnapshot {
                aggregate_id: show.clone(),
                payload: r#"{"seats":{}}"#.to_owned(),
                last_sequence: 1,
                revision: 1,
                format: "v1|seat_booked.1".to_owned(),
            }),
        )
        .await
        .unwrap();
    let book = |seat: &str| BookSeat {
        seat: seat.into(),
        fan: "panda".into(),
        booking_id: Uuid::now_v7(),
    };
    assert_eq!(
        cqrsx
            .execute::<Show>(&show, CommandId::generate(), book("A1"))
            .await
            .unwrap_err(),
        CommandError::Rejected(ShowError::SeatTaken { seat: "A1".into() }),
        "the snapshot of the other format is not used"
    );
    cqrsx.execute::<Show>(&show, CommandId::generate(), book("A2")).await.unwrap();
    let snapshot = cqrsx.journal().unwrap().snapshot::<Show>(&show).await.unwrap().unwrap();
    assert_eq!((snapshot.revision, snapshot.last_sequence), (2, 2));
    assert_eq!(snapshot.format, "v1;seat_booked.2|seat_booked.1;seat_booked.2");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&snapshot.payload).unwrap(),
        json!({"seats": {"A1": "fox", "A2": "panda"}})
    );
}

const SEAT_BOOKED_V1: &str = r#"{"seat":"A1","holder":"fox","booking_id":"00000000-0000-0000-0000-000000000001"}"#;
const SEAT_BOOKED_V2: &str = r#"{"seat":"A2","fan":"panda","booking_id":"00000000-0000-0000-0000-000000000002"}"#;

/// The scenario of the snapshot of another format, with the history written by the test tools: the rows of the older
/// release and its snapshot are put in the journal, the samples of the formats and of the state are checked.
#[tokio::test]
async fn a_stored_history_and_a_snapshot_of_the_old_release_are_read_through_the_test_tools() {
    assert_every_format_has_a_sample::<ShowEvent>(&[("seat_booked", 1, SEAT_BOOKED_V1), ("seat_booked", 2, SEAT_BOOKED_V2)]);
    assert_state_sample::<Show>(
        Show::STATE_VERSION,
        &[("seat_booked", 1, SEAT_BOOKED_V1), ("seat_booked", 2, SEAT_BOOKED_V2)],
        r#"{"seats":{"A1":"fox","A2":"panda"}}"#,
    );

    let cqrsx = Cqrsx::from_lookup("SHOP", |name| (name == "SHOP_SNAPSHOT_EVERY").then(|| "100".to_owned()))
        .event_store(InMemory)
        .projections(InMemory)
        .module(box_office)
        .module(wallets)
        .build()
        .await
        .unwrap();
    let show = "s-test-tools".to_owned();
    let history = stored_history::<Show>(&show, &[("seat_booked", 1, SEAT_BOOKED_V1)]);
    // The snapshot of the older release: its state would free the seat.
    let snapshot = SerializedSnapshot {
        aggregate_id: show.clone(),
        payload: r#"{"seats":{}}"#.to_owned(),
        last_sequence: 1,
        revision: 1,
        format: "v1|seat_booked.1".to_owned(),
    };
    cqrsx
        .journal()
        .unwrap()
        .persist::<Show>(&history, Some(snapshot))
        .await
        .unwrap();
    let book = |seat: &str| BookSeat {
        seat: seat.into(),
        fan: "panda".into(),
        booking_id: Uuid::now_v7(),
    };
    assert_eq!(
        cqrsx
            .execute::<Show>(&show, CommandId::generate(), book("A1"))
            .await
            .unwrap_err(),
        CommandError::Rejected(ShowError::SeatTaken { seat: "A1".into() }),
        "the snapshot of the other format is not used"
    );
    cqrsx.execute::<Show>(&show, CommandId::generate(), book("A2")).await.unwrap();
    let snapshot = cqrsx.journal().unwrap().snapshot::<Show>(&show).await.unwrap().unwrap();
    assert_eq!(snapshot.format, "v1;seat_booked.2|seat_booked.1;seat_booked.2");
    assert_state_sample::<Show>(
        Show::STATE_VERSION,
        &[("seat_booked", 1, SEAT_BOOKED_V1), ("seat_booked", 2, SEAT_BOOKED_V2)],
        &snapshot.payload,
    );
}

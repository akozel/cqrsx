//! The path of `tests/in_memory/planning.rs` through modules on the framework in memory: a box office whose bookings go into
//! the fans' wallets by a step of a chain, whose recorded tickets are mailed through a dependency, with a view of the
//! halls; the commands, the tasks, the view and the chain's causation, written with the derive macros.
use crate::modules::*;
use cqrsx_core::{
    command::{CommandError, causation::CORRELATION_ID},
    domain::aggregate::Aggregate,
    domain::command::CommandId,
    journal::repository::EventRepository,
    memory::task_queue::TaskStatus,
};
use cqrsx_framework::{Cqrsx, memory::InMemory};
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
        tasks[1].entry.task.metadata()["to"],
        "fox",
        "the label is kept in the metadata"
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

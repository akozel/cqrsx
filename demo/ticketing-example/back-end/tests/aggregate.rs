//! Step 1, an aggregate: the box office with nothing but `Concert`, over a journal in memory. A
//! command is accepted, rejected or recognised as a repeat; no view and no task handler exist yet.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::{command::CommandError, domain::command::CommandId};
use cqrsx_framework::{
    Cqrsx,
    memory::InMemory,
    module::Module,
    settings::Settings,
    setup::{Setup, SetupError},
};
use support::{announce, book, concert_id, events};
use ticketing_example::concert::domain::{Concert, ConcertError, ConcertRules};

/// The module of this step: the aggregate with its rules, and nothing else.
fn concert(_: &Setup) -> Result<Module, SetupError> {
    Ok(Module::new("concert").aggregate::<Concert>(ConcertRules { ticket_limit: 4 }))
}

async fn box_office() -> Cqrsx {
    Cqrsx::with_settings(Settings::default())
        .event_store(InMemory)
        .module(concert)
        .build()
        .await
        .unwrap()
}

#[tokio::test]
async fn a_command_is_accepted_as_one_event_or_rejected_with_nothing_written() {
    let cqrsx = box_office().await;
    let concert = concert_id();
    cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), announce())
        .await
        .unwrap();

    let accepted = cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), book("B4", "fox"))
        .await;
    let report = accepted.unwrap();
    assert_eq!(report.events.len(), 1);
    assert_eq!(
        report.events[0].sequence, 2,
        "the second event of this concert"
    );

    let rejected = cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), book("B4", "panda"))
        .await;
    assert!(matches!(
        rejected,
        Err(CommandError::Rejected(ConcertError::SeatTaken { .. }))
    ));
    assert_eq!(events::<Concert>(&cqrsx, &concert).await.len(), 2);
}

#[tokio::test]
async fn the_same_command_id_is_applied_once() {
    let cqrsx = box_office().await;
    let concert = concert_id();
    cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), announce())
        .await
        .unwrap();

    // Fox books B4; the answer is lost on the way, so the caller sends the same command again, under the same id.
    let command_id = CommandId::generate();
    let booking = book("B4", "fox");
    let first = cqrsx
        .execute::<Concert>(&concert, command_id, booking.clone())
        .await
        .unwrap();
    let again = cqrsx
        .execute::<Concert>(&concert, command_id, booking)
        .await;

    let booked = first.events[0].sequence;
    assert_eq!(
        again.unwrap_err(),
        CommandError::Duplicate { sequence: booked }
    );
    let written = events::<Concert>(&cqrsx, &concert).await;
    assert_eq!(written.len(), 2, "the announcement and one booking");
}

#[tokio::test]
async fn the_event_commits_together_with_the_task_that_follows_it() {
    let cqrsx = box_office().await;
    let concert = concert_id();
    cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), announce())
        .await
        .unwrap();

    let booked = cqrsx
        .execute::<Concert>(&concert, CommandId::generate(), book("B4", "fox"))
        .await;

    // The reactions of `Concert` planned it. Nobody runs it in this step: it waits in the outbox.
    let planned: Vec<String> = booked
        .unwrap()
        .tasks
        .iter()
        .map(|task| task.format().to_string())
        .collect();
    assert_eq!(planned, ["record_ticket v2"]);
    assert_eq!(cqrsx.outbox().unwrap().tasks().len(), 1);
}

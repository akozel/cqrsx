//! Release 2 on the history release 1 left: the journal of `metallica` and `dino` as it lies in
//! `db/` (the events, the snapshot, the pending task of the seat A2), written into a journal in memory
//! and continued by the code of release 2. A task, a command and a view of release 2 meet events,
//! a snapshot and a task of version 1.
#![allow(clippy::unwrap_used)]
mod support;

use cqrsx_core::{
    domain::command::CommandId,
    journal::{repository::EventRepository, snapshot::SerializedSnapshot},
    memory::task_queue::TaskStatus,
    task::NewTask,
    testing::stored::stored_history,
};
use serde_json::{Value, json};
use std::time::Duration;
use support::{Mailbox, box_office, cancel, events, fan_id};
use ticketing_example::{
    concert::{
        application::views::concert_hall::ConcertHallView,
        domain::{Concert, ConcertEvent},
    },
    fan::{
        application::{record_ticket::RecordTicketV1, views::fan_wallet::FanWalletView},
        domain::{Fan, FanEvent},
    },
    shared::domain::{ConcertId, venue::VENUE},
};

/// The events of `metallica` as release 1 stored them (`db/postgres/20-history.sql`).
const METALLICA: &[(&str, i32, &str)] = &[
    (
        "ConcertAnnounced",
        1,
        r#"{"artist":"Metallica","city":"Tbilisi","date":"2027-06-12","capacity":40}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E5","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","price":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E6","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","price":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E7","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","price":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"E8","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bced58893257","price":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E5","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","cancellation_id":"01a2491d-19e2-751d-93d7-bceecbab2be7","refund":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E6","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","cancellation_id":"01a2491d-19e2-751d-93d7-bcef13872e37","refund":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E7","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","cancellation_id":"01a2491d-19e2-751d-93d7-bcf025b47662","refund":50}"#,
    ),
    (
        "BookingCancelled",
        1,
        r#"{"seat":"E8","fan_id":"dino","booking_id":"01a2491d-19e2-751d-93d7-bced58893257","cancellation_id":"01a2491d-19e2-751d-93d7-bcf17e8c993b","refund":50}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"A1","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5","price":120}"#,
    ),
    (
        "SeatBooked",
        1,
        r#"{"seat":"A2","fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcf30a012b02","price":120}"#,
    ),
];

/// The events of `dino` as release 1 stored them.
const DINO: &[(&str, i32, &str)] = &[
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","concert_id":"metallica","seat":"E5","price":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","concert_id":"metallica","seat":"E6","price":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","concert_id":"metallica","seat":"E7","price":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bced58893257","concert_id":"metallica","seat":"E8","price":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcea9913edf2","cancellation_id":"01a2491d-19e2-751d-93d7-bceecbab2be7","concert_id":"metallica","seat":"E5","refund":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcebca934666","cancellation_id":"01a2491d-19e2-751d-93d7-bcef13872e37","concert_id":"metallica","seat":"E6","refund":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcecbaa39588","cancellation_id":"01a2491d-19e2-751d-93d7-bcf025b47662","concert_id":"metallica","seat":"E7","refund":50}"#,
    ),
    (
        "TicketCancelled",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bced58893257","cancellation_id":"01a2491d-19e2-751d-93d7-bcf17e8c993b","concert_id":"metallica","seat":"E8","refund":50}"#,
    ),
    (
        "TicketRecorded",
        1,
        r#"{"booking_id":"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5","concert_id":"metallica","seat":"A1","price":120}"#,
    ),
];

/// The state release 1 snapshotted after the tenth event of `metallica`.
const SNAPSHOT_OF_RELEASE_1: &str = r#"{"info":{"artist":"Metallica","city":"Tbilisi","date":"2027-06-12"},"bookings":{"A1":{"fan_id":"dino","fan_name":"Dino","booking_id":"01a2491d-19e2-751d-93d7-bcf2eb2e7fa5","price":120}}}"#;

/// What was left in the queue when release 1 stopped: `record_ticket` of version 1 for the seat A2.
fn pending_task() -> NewTask {
    let task = NewTask::try_new(RecordTicketV1 {
        booking_id: "01a2491d-19e2-751d-93d7-bcf30a012b02".parse().unwrap(),
        concert_id: "metallica".parse().unwrap(),
        seat: VENUE.seat("A2").unwrap().id,
        price: 120,
        fan_id: "dino".parse().unwrap(),
    })
    .unwrap();
    let Value::Object(metadata) = json!({
        "command_id": "01a2491d-1ec5-71b2-9fdf-c91047645d1b",
        "correlation_id": "01a2491d-1ec5-71b2-9fdf-c91047645d1b",
    }) else {
        unreachable!()
    };
    task.with_metadata(metadata)
}

fn metallica() -> ConcertId {
    "metallica".parse().unwrap()
}

#[tokio::test(start_paused = true)]
async fn release_2_continues_the_history_of_release_1() {
    let mailbox = Mailbox::delivering();
    let cqrsx = box_office(&mailbox).await;
    let journal = cqrsx.journal().unwrap();

    // The journal of release 1: ten events with their snapshot, then the eleventh with its task.
    let concert_rows = stored_history::<Concert>("metallica", METALLICA);
    let snapshot = SerializedSnapshot {
        aggregate_id: "metallica".into(),
        last_sequence: 10,
        revision: 1,
        format: "v1|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.1".into(),
        payload: SNAPSHOT_OF_RELEASE_1.into(),
    };
    journal
        .persist::<Concert>(&concert_rows[..10], Some(snapshot))
        .await
        .unwrap();
    journal
        .persist_with_tasks::<Concert>(&concert_rows[10..], None, &[pending_task()])
        .await
        .unwrap();
    journal
        .persist::<Fan>(&stored_history::<Fan>("dino", DINO), None)
        .await
        .unwrap();

    // The task of version 1 runs on the handler of version 1: the ticket of A2 is recorded in cents.
    let queue = cqrsx.outbox().unwrap();
    assert_eq!(queue.tasks().len(), 1);
    while cqrsx.run_tasks().await.unwrap() > 0 {}
    let ledger = journal.events::<Fan>("dino").await.unwrap();
    assert_eq!(
        ledger.len(),
        10,
        "the ticket of A2 is the tenth event of dino"
    );
    let recorded = &ledger[9];
    assert_eq!(
        (recorded.event_type.as_str(), recorded.event_version),
        ("TicketRecorded", 2),
        "the handler of version 1 wrote the event of version 2"
    );
    let ledger = events::<Fan>(&cqrsx, &fan_id("dino")).await;
    let FanEvent::TicketRecorded(recorded) = &ledger[9].payload else {
        panic!("the tenth event of dino is not a ticket")
    };
    assert_eq!(recorded.price_cents, 12_000);
    let statuses: Vec<_> = queue.tasks().iter().map(|task| task.status).collect();
    assert!(
        statuses
            .iter()
            .all(|status| *status == TaskStatus::Completed),
        "{statuses:?}"
    );
    let v1 = queue
        .tasks()
        .into_iter()
        .find(|task| task.entry.task.format().to_string() == "record_ticket v1")
        .unwrap();
    assert_eq!(v1.status, TaskStatus::Completed);

    // A command of release 2 on the concert of release 1: the booking made at 120 euros is refunded
    // in cents.
    cqrsx
        .execute::<Concert>(&metallica(), CommandId::generate(), cancel("A1", "dino"))
        .await
        .unwrap();
    let history = journal.events::<Concert>("metallica").await.unwrap();
    let last = history.last().unwrap();
    assert_eq!(
        (last.event_type.as_str(), last.event_version),
        ("BookingCancelled", 2)
    );
    let concert_events = events::<Concert>(&cqrsx, &metallica()).await;
    let ConcertEvent::BookingCancelled(cancelled) = &concert_events.last().unwrap().payload else {
        panic!("the last event of metallica is not a cancellation")
    };
    assert_eq!(cancelled.refund_cents, 12_000);

    let snapshot = journal
        .snapshot::<Concert>("metallica")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            snapshot.format.as_str(),
            snapshot.last_sequence,
            snapshot.revision
        ),
        (
            "v2;BookingCancelled.2;SeatBooked.2|ConcertAnnounced.1;SeatBooked.1;BookingCancelled.1;BookingCancelled.2",
            12,
            2
        )
    );

    // The refund is mailed, in euros and cents.
    while cqrsx.run_tasks().await.unwrap() > 0 {
        tokio::time::advance(Duration::from_secs(1)).await;
    }
    assert!(
        mailbox
            .subjects()
            .contains(&"Refund of 120.00 EUR for metallica, seat A1".to_owned()),
        "{:?}",
        mailbox.subjects()
    );

    // The views of release 2 read what release 1 built and what release 2 adds.
    cqrsx.catch_up().await.unwrap();
    let hall = cqrsx
        .view::<ConcertHallView>()
        .get(&metallica())
        .await
        .unwrap()
        .unwrap();
    assert_eq!((hall.view.sold, hall.view.revenue_cents), (1, Some(12_000)));
    let wallet = cqrsx
        .view::<FanWalletView>()
        .get(&fan_id("dino"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (wallet.view.active, wallet.view.spent_cents),
        (1, Some(12_000))
    );
}
